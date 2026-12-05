use std::{collections::BTreeSet, fs::File, path::Path, sync::Arc, time::Instant};

use anyhow::{Context, Result, bail};
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use chrono::Utc;
use encoding_rs::WINDOWS_1252;
use encoding_rs_io::DecodeReaderBytesBuilder;
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use rusqlite::{Connection, params};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tracing::info;
use zip::ZipArchive;

const NE_STATES: [&str; 9] = ["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"];
const ESTABLISHMENT_COLUMNS: usize = 30;
const COMPANY_COLUMNS: usize = 7;
const COMPANY_NATUREZA_INDEX: usize = 2;
const COMPANY_PORTE_INDEX: usize = 5;
const PROGRESS_INTERVAL: u64 = 250_000;

#[derive(Debug, Serialize)]
struct Reject {
    source_file: String,
    source_sha256: String,
    source_record_number: u64,
    field: String,
    reason: String,
}

#[derive(Debug, Serialize)]
struct RunReport {
    run_id: String,
    silver_run_id: String,
    publication: String,
    transform_version: String,
    status: String,
    input_files: usize,
    establishments_read: u64,
    establishments_ne: u64,
    establishments_rejected: u64,
    roots_ne: usize,
    companies_matched: usize,
    companies_missing: usize,
    parquet_rows: u64,
    outputs: Vec<String>,
    quarantine_path: Option<String>,
}

pub fn run(publication: &str, lake: &Path, transform_version: &str) -> Result<()> {
    let bronze_layout =
        crate::lake::LakeLayout::new(lake, crate::config::Publication::parse(publication)?);
    let establishment_inputs = crate::services::bronze::verified_inputs(
        &bronze_layout,
        lake,
        publication,
        "Estabelecimentos",
    )?;
    let company_inputs =
        crate::services::bronze::verified_inputs(&bronze_layout, lake, publication, "Empresas")?;
    let mut establishments = establishment_inputs
        .into_iter()
        .map(|input| input.path)
        .collect::<Vec<_>>();
    let mut companies = company_inputs
        .into_iter()
        .map(|input| input.path)
        .collect::<Vec<_>>();
    establishments.sort();
    companies.sort();
    if establishments.len() != 10 || companies.len() != 10 {
        bail!(
            "Silver requires ten verified Bronze fragments for both datasets (found {} establishment and {} company files)",
            establishments.len(),
            companies.len()
        );
    }

    let run_id = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let started = Instant::now();
    info!(
        event = "silver_cnpj_ingestion_started",
        publication,
        silver_run_id = run_id,
        transform_version,
        establishment_files = establishments.len(),
        company_files = companies.len()
    );
    let staging = lake
        .join("staging/silver/cnpj")
        .join(publication)
        .join(&run_id);
    std::fs::create_dir_all(&staging)
        .with_context(|| format!("creating staging {}", staging.display()))?;
    let quarantine_path = staging.join("quarantine.jsonl");
    let mut rejects = Vec::new();
    let roots_db = Connection::open(staging.join("roots.sqlite"))?;
    roots_db.execute_batch("CREATE TABLE roots (cnpj TEXT PRIMARY KEY, natureza TEXT, porte TEXT, source_file TEXT, source_sha256 TEXT, source_record INTEGER);")?;

    let mut report = RunReport {
        run_id: run_id.clone(),
        silver_run_id: run_id.clone(),
        publication: publication.to_owned(),
        transform_version: transform_version.to_owned(),
        status: "failed".into(),
        input_files: 0,
        establishments_read: 0,
        establishments_ne: 0,
        establishments_rejected: 0,
        roots_ne: 0,
        companies_matched: 0,
        companies_missing: 0,
        parquet_rows: 0,
        outputs: Vec::new(),
        quarantine_path: None,
    };
    let mut root_set = BTreeSet::new();
    for path in &establishments {
        let file_started = Instant::now();
        let file = file_name(path);
        let records_before = report.establishments_read;
        let rejected_before = report.establishments_rejected;
        let ne_before = report.establishments_ne;
        info!(
            event = "silver_cnpj_file_started",
            publication,
            silver_run_id = run_id,
            stage = "establishment_validation",
            file
        );
        let sha = hash_file(path)?;
        let mut archive = ZipArchive::new(File::open(path)?)?;
        ensure_single_entry(&archive, path)?;
        let entry = archive.by_index(0)?;
        let decoder = DecodeReaderBytesBuilder::new()
            .encoding(Some(WINDOWS_1252))
            .build(entry);
        let mut reader = csv::ReaderBuilder::new()
            .delimiter(b';')
            .has_headers(false)
            .flexible(true)
            .from_reader(decoder);
        for (idx, record) in reader.records().enumerate() {
            report.establishments_read += 1;
            let record_number = idx as u64 + 1;
            if record_number.is_multiple_of(PROGRESS_INTERVAL) {
                info!(
                    event = "silver_cnpj_file_progress",
                    publication,
                    silver_run_id = run_id,
                    stage = "establishment_validation",
                    file,
                    records_processed = record_number
                );
            }
            let record = match record {
                Ok(r) if r.len() == ESTABLISHMENT_COLUMNS => r,
                Ok(_) => {
                    rejects.push(Reject {
                        source_file: file_name(path),
                        source_sha256: sha.clone(),
                        source_record_number: record_number,
                        field: "record".into(),
                        reason: "unexpected_column_count".into(),
                    });
                    report.establishments_rejected += 1;
                    continue;
                }
                Err(_) => {
                    bail!(
                        "CSV decode/parse failure in {} record {}",
                        path.display(),
                        record_number
                    );
                }
            };
            let uf = record.get(19).unwrap_or("").trim();
            if !NE_STATES.contains(&uf) {
                continue;
            }
            let basic = record.get(0).unwrap_or("");
            let order = record.get(1).unwrap_or("");
            let dv = record.get(2).unwrap_or("");
            if !crate::domain::is_valid_cnpj_root(basic)
                || !crate::domain::is_valid_cnpj_order(order)
                || dv.len() != 2
                || !dv.bytes().all(|b| b.is_ascii_digit())
            {
                rejects.push(Reject {
                    source_file: file_name(path),
                    source_sha256: sha.clone(),
                    source_record_number: record_number,
                    field: "cnpj".into(),
                    reason: "invalid_cnpj_segments".into(),
                });
                report.establishments_rejected += 1;
                continue;
            }
            root_set.insert(basic.to_owned());
            report.establishments_ne += 1;
        }
        report.input_files += 1;
        info!(
            event = "silver_cnpj_file_completed",
            publication,
            silver_run_id = run_id,
            stage = "establishment_validation",
            file,
            sha256 = sha,
            records = report.establishments_read - records_before,
            ne_records = report.establishments_ne - ne_before,
            rejected_records = report.establishments_rejected - rejected_before,
            elapsed_ms = file_started.elapsed().as_millis() as u64
        );
    }
    report.roots_ne = root_set.len();

    let mut matched = BTreeSet::new();
    for path in &companies {
        let file_started = Instant::now();
        let file = file_name(path);
        let mut records_processed = 0u64;
        info!(
            event = "silver_cnpj_file_started",
            publication,
            silver_run_id = run_id,
            stage = "company_matching",
            file
        );
        let sha = hash_file(path)?;
        let mut archive = ZipArchive::new(File::open(path)?)?;
        ensure_single_entry(&archive, path)?;
        let entry = archive.by_index(0)?;
        let decoder = DecodeReaderBytesBuilder::new()
            .encoding(Some(WINDOWS_1252))
            .build(entry);
        let mut reader = csv::ReaderBuilder::new()
            .delimiter(b';')
            .has_headers(false)
            .flexible(true)
            .from_reader(decoder);
        let transaction = roots_db.unchecked_transaction()?;
        let mut insert = transaction.prepare_cached("INSERT OR IGNORE INTO roots (cnpj,natureza,porte,source_file,source_sha256,source_record) VALUES (?1,?2,?3,?4,?5,?6)")?;
        for (idx, record) in reader.records().enumerate() {
            records_processed += 1;
            if records_processed.is_multiple_of(PROGRESS_INTERVAL) {
                info!(
                    event = "silver_cnpj_file_progress",
                    publication,
                    silver_run_id = run_id,
                    stage = "company_matching",
                    file,
                    records_processed
                );
            }
            let record =
                record.with_context(|| format!("parsing {} record {}", path.display(), idx + 1))?;
            if record.len() != COMPANY_COLUMNS {
                bail!(
                    "{} record {}: expected 7 columns, got {}",
                    path.display(),
                    idx + 1,
                    record.len()
                );
            }
            let basic = record.get(0).unwrap_or("");
            if !root_set.contains(basic) {
                continue;
            }
            let natureza = record.get(COMPANY_NATUREZA_INDEX).unwrap_or("");
            let porte = record.get(COMPANY_PORTE_INDEX).unwrap_or("");
            let inserted = insert.execute(params![
                basic,
                natureza,
                porte,
                file_name(path),
                sha,
                idx as u64 + 1
            ])?;
            if inserted > 0 {
                matched.insert(basic.to_owned());
            }
        }
        drop(insert);
        transaction.commit()?;
        report.input_files += 1;
        info!(
            event = "silver_cnpj_file_completed",
            publication,
            silver_run_id = run_id,
            stage = "company_matching",
            file,
            sha256 = sha,
            records = records_processed,
            elapsed_ms = file_started.elapsed().as_millis() as u64
        );
    }
    report.companies_matched = matched.len();
    report.companies_missing = root_set.len().saturating_sub(matched.len());
    if report.companies_missing > 0 {
        bail!(
            "{} NE CNPJ roots have no matching Empresas record; blocking Silver publication",
            report.companies_missing
        );
    }

    // Second pass writes only the approved regional projection; raw fields stay out of Silver.
    let schema = Arc::new(output_schema());
    let mut writers = std::collections::HashMap::new();
    for path in &establishments {
        let file_started = Instant::now();
        let file = file_name(path);
        let mut records_processed = 0u64;
        let mut projected_rows = 0u64;
        info!(
            event = "silver_cnpj_file_started",
            publication,
            silver_run_id = run_id,
            stage = "regional_projection",
            file
        );
        let sha = hash_file(path)?;
        let mut archive = ZipArchive::new(File::open(path)?)?;
        let entry = archive.by_index(0)?;
        let decoder = DecodeReaderBytesBuilder::new()
            .encoding(Some(WINDOWS_1252))
            .build(entry);
        let mut reader = csv::ReaderBuilder::new()
            .delimiter(b';')
            .has_headers(false)
            .flexible(true)
            .from_reader(decoder);
        let mut batches: std::collections::HashMap<String, Vec<Vec<String>>> =
            std::collections::HashMap::new();
        for (idx, record) in reader.records().enumerate() {
            records_processed += 1;
            if records_processed.is_multiple_of(PROGRESS_INTERVAL) {
                info!(
                    event = "silver_cnpj_file_progress",
                    publication,
                    silver_run_id = run_id,
                    stage = "regional_projection",
                    file,
                    records_processed,
                    projected_rows
                );
            }
            let record =
                record.with_context(|| format!("parsing {} record {}", path.display(), idx + 1))?;
            if record.len() != ESTABLISHMENT_COLUMNS {
                continue;
            }
            let uf = record.get(19).unwrap_or("").trim();
            if !NE_STATES.contains(&uf) {
                continue;
            }
            let (basic, order, dv) = (
                record.get(0).unwrap_or(""),
                record.get(1).unwrap_or(""),
                record.get(2).unwrap_or(""),
            );
            if !root_set.contains(basic) {
                continue;
            }
            let enrichment: Option<(String, String)> = roots_db
                .query_row(
                    "SELECT natureza,porte FROM roots WHERE cnpj=?1",
                    [basic],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .ok();
            let Some((natureza, porte)) = enrichment else {
                continue;
            };
            let row = vec![
                publication.into(),
                basic.into(),
                order.into(),
                dv.into(),
                format!("{basic}{order}{dv}"),
                record.get(3).unwrap_or("").into(),
                record.get(5).unwrap_or("").into(),
                record.get(10).unwrap_or("").into(),
                record.get(11).unwrap_or("").into(),
                uf.into(),
                record.get(20).unwrap_or("").into(),
                natureza,
                porte,
                file_name(path),
                sha.clone(),
                (idx as u64 + 1).to_string(),
                transform_version.into(),
            ];
            batches.entry(uf.into()).or_default().push(row);
            projected_rows += 1;
        }
        for (uf, rows) in batches {
            if !writers.contains_key(&uf) {
                writers.insert(uf.clone(), create_writer(&staging, &uf, schema.clone())?);
            }
            if let Some(writer) = writers.get_mut(&uf) {
                write_rows(writer, &schema, rows)?;
            }
        }
        info!(
            event = "silver_cnpj_file_completed",
            publication,
            silver_run_id = run_id,
            stage = "regional_projection",
            file,
            sha256 = sha,
            records = records_processed,
            projected_rows,
            elapsed_ms = file_started.elapsed().as_millis() as u64
        );
    }
    let destination = lake
        .join("silver/cnpj")
        .join(publication)
        .join(format!("run={run_id}"));
    for (uf, writer) in writers {
        writer.close().context("closing parquet writer")?;
        report.outputs.push(
            destination
                .join(format!("uf={uf}/part-000.parquet"))
                .display()
                .to_string(),
        );
    }
    drop(roots_db);
    std::fs::remove_file(staging.join("roots.sqlite"))?;
    report.quarantine_path = Some(destination.join("quarantine.jsonl").display().to_string());
    report.status = "published".into();
    report.parquet_rows = report
        .establishments_ne
        .saturating_sub(report.establishments_rejected);
    std::fs::write(
        &quarantine_path,
        rejects
            .iter()
            .map(serde_json::to_string)
            .collect::<std::result::Result<Vec<_>, _>>()?
            .join("\n"),
    )?;
    let input_hashes = establishments
        .iter()
        .chain(companies.iter())
        .map(|path| Ok(serde_json::json!({"name":file_name(path),"sha256":hash_file(path)?})))
        .collect::<Result<Vec<_>>>()?;
    let artifacts = report.outputs.iter().map(|output| { let path=Path::new(output); let staged=staging.join(path.parent().and_then(Path::file_name).unwrap_or_default()).join(path.file_name().unwrap_or_default()); Ok(serde_json::json!({"path":path.parent().and_then(Path::file_name).unwrap_or_default().to_string_lossy().to_string()+"/"+path.file_name().and_then(|v|v.to_str()).unwrap_or("part.parquet"),"sha256":hash_file(&staged)?,"size_bytes":std::fs::metadata(&staged)?.len()})) }).collect::<Result<Vec<_>>>()?;
    std::fs::write(
        staging.join("silver_manifest.json"),
        serde_json::to_vec_pretty(
            &serde_json::json!({"silver_run_id":run_id,"publication":publication,"status":"published","transform_version":transform_version,"schema_version":"1","source":"Receita Federal CNPJ","input_hashes":input_hashes,"artifacts":artifacts,"establishments_ne":report.parquet_rows}),
        )?,
    )?;
    if destination.exists() {
        bail!(
            "Silver run destination already exists: {}",
            destination.display()
        );
    }
    std::fs::create_dir_all(destination.parent().unwrap())?;
    std::fs::rename(&staging, &destination).context("atomically promoting Silver output")?;
    let report_path = lake
        .join("reports/silver/cnpj")
        .join(publication)
        .join(format!("{run_id}.json"));
    std::fs::create_dir_all(report_path.parent().unwrap())?;
    std::fs::write(&report_path, serde_json::to_vec_pretty(&report)?)?;
    info!(
        event = "silver_cnpj_ingestion_completed",
        publication,
        silver_run_id = run_id,
        status = report.status,
        input_files = report.input_files,
        establishments_read = report.establishments_read,
        establishments_ne = report.establishments_ne,
        establishments_rejected = report.establishments_rejected,
        roots_ne = report.roots_ne,
        companies_matched = report.companies_matched,
        parquet_rows = report.parquet_rows,
        parquet_files = report.outputs.len(),
        report_path = %report_path.display(),
        elapsed_ms = started.elapsed().as_millis() as u64
    );
    Ok(())
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("unknown.zip")
        .to_owned()
}
fn hash_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    std::io::copy(&mut file, &mut Sha256Writer(&mut hasher))?;
    Ok(format!("{:x}", hasher.finalize()))
}
struct Sha256Writer<'a>(&'a mut Sha256);
impl std::io::Write for Sha256Writer<'_> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.update(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn ensure_single_entry<R: std::io::Read + std::io::Seek>(
    archive: &ZipArchive<R>,
    path: &Path,
) -> Result<()> {
    if archive.len() != 1 {
        bail!("{} must contain exactly one data entry", path.display());
    }
    Ok(())
}
fn output_schema() -> Schema {
    Schema::new(
        vec![
            "publicacao",
            "cnpj_basico",
            "cnpj_ordem",
            "cnpj_dv",
            "cnpj14",
            "matriz_filial",
            "situacao_cadastral",
            "data_inicio_atividade",
            "cnae_principal",
            "uf",
            "municipio_rfb",
            "natureza_juridica",
            "porte",
            "source_file",
            "source_sha256",
            "source_record_number",
            "transform_version",
        ]
        .into_iter()
        .map(|n| Field::new(n, DataType::Utf8, true))
        .collect::<Vec<_>>(),
    )
}
fn create_writer(dir: &Path, uf: &str, schema: Arc<Schema>) -> Result<ArrowWriter<File>> {
    let p = dir.join(format!("uf={uf}"));
    std::fs::create_dir_all(&p)?;
    let f = File::create(p.join("part-000.parquet"))?;
    Ok(ArrowWriter::try_new(
        f,
        schema,
        Some(
            WriterProperties::builder()
                .set_compression(Compression::ZSTD(Default::default()))
                .build(),
        ),
    )?)
}
fn write_rows(
    writer: &mut ArrowWriter<File>,
    schema: &Arc<Schema>,
    rows: Vec<Vec<String>>,
) -> Result<()> {
    let columns = (0..schema.fields().len())
        .map(|i| {
            Arc::new(StringArray::from(
                rows.iter().map(|r| r[i].as_str()).collect::<Vec<_>>(),
            )) as ArrayRef
        })
        .collect();
    writer.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
    Ok(())
}
