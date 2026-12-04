use std::{
    fs::File,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rusqlite::Connection;
use serde::Serialize;
use sha2::{Digest, Sha256};

pub(super) const RULES_VERSION: &str = "1";
#[derive(Debug, Serialize)]
struct ComparisonReport {
    comparison_run_id: String,
    base_period: String,
    comparison_period: String,
    base_silver_run_id: String,
    comparison_silver_run_id: String,
    base_gold_run_id: String,
    comparison_gold_run_id: String,
    base_rows: u64,
    comparison_rows: u64,
    base_total: u64,
    comparison_total: u64,
    intersection: u64,
    only_base: u64,
    only_comparison: u64,
    base_invalid: u64,
    comparison_invalid: u64,
    active_base: u64,
    active_comparison: u64,
    active_variation_absolute: i64,
    active_variation_percent: Option<f64>,
    distinct_companies_base: u64,
    distinct_companies_comparison: u64,
    company_variation_absolute: i64,
    company_variation_percent: Option<f64>,
    cnae_dimension_base: String,
    cnae_dimension_comparison: String,
    active_rows_with_cnae_classification_base: u64,
    active_rows_with_cnae_classification_comparison: u64,
    cnae_classification_coverage_percent_base: Option<f64>,
    cnae_classification_coverage_percent_comparison: Option<f64>,
    municipality_mapping_base: String,
    municipality_mapping_comparison: String,
    active_rows_with_municipality_mapping_base: u64,
    active_rows_with_municipality_mapping_comparison: u64,
    municipality_mapping_coverage_percent_base: Option<f64>,
    municipality_mapping_coverage_percent_comparison: Option<f64>,
    category_counts: serde_json::Value,
    code_version: String,
    rules_version: String,
    status: String,
    publication_error: Option<String>,
    details_path: String,
    aggregates_path: String,
    base_quarantine_path: String,
    comparison_quarantine_path: String,
}

#[derive(Debug)]
pub(super) struct Snapshot {
    pub(super) period: String,
    pub(super) silver_run_id: String,
    pub(super) gold_run_id: String,
    pub(super) dir: PathBuf,
    pub(super) silver_manifest_sha256: String,
    pub(super) gold_manifest_sha256: String,
    pub(super) gold_active: u64,
    pub(super) silver_rows: u64,
    pub(super) cnae_dimension: String,
    pub(super) municipality_mapping: String,
    pub(super) cnae_unmapped_active: u64,
    pub(super) municipality_pending_active: u64,
    pub(super) bronze_inputs: Vec<serde_json::Value>,
    pub(super) silver_schema_version: String,
    pub(super) gold_schema_version: String,
}

pub fn run(lake: &Path, base_period: &str, comparison_period: &str, dry_run: bool) -> Result<()> {
    if base_period >= comparison_period {
        bail!("comparison period must be later than base period")
    }
    let base = resolve_snapshot(lake, base_period)?;
    let comparison = resolve_snapshot(lake, comparison_period)?;

    let run_id = Utc::now().format("%Y%m%dT%H%M%S%fZ").to_string();
    let staging = lake
        .join("staging/comparison/cnpj/establishments")
        .join(format!("run={run_id}"));
    std::fs::create_dir_all(&staging)?;
    let mut db = Connection::open(staging.join("comparison.sqlite"))?;
    super::staging::initialize_comparison_db(&db)?;
    let base_invalid = super::staging::load_snapshot(
        &mut db,
        &base,
        "base",
        &staging.join("quarantine_base.jsonl"),
    )?;
    let comparison_invalid = super::staging::load_snapshot(
        &mut db,
        &comparison,
        "newer",
        &staging.join("quarantine_comparison.jsonl"),
    )?;
    let base_rows: u64 = db.query_row("SELECT COUNT(*) FROM base", [], |r| r.get(0))?;
    let comparison_rows: u64 = db.query_row("SELECT COUNT(*) FROM newer", [], |r| r.get(0))?;
    let base_total = base_rows + base_invalid;
    let comparison_total = comparison_rows + comparison_invalid;
    if base_total != base.silver_rows || comparison_total != comparison.silver_rows {
        bail!(
            "Silver row counts do not reconcile after CNPJ quarantine: base {base_total}/{}; comparison {comparison_total}/{}",
            base.silver_rows,
            comparison.silver_rows
        )
    }
    let intersection: u64 = db.query_row(
        "SELECT COUNT(*) FROM base b JOIN newer n USING(cnpj14)",
        [],
        |r| r.get(0),
    )?;
    let only_base = base_rows - intersection;
    let only_comparison = comparison_rows - intersection;
    super::staging::insert_differences(&db)?;
    let active_base: u64 =
        db.query_row("SELECT COUNT(*) FROM base WHERE status='02'", [], |r| {
            r.get(0)
        })?;
    let active_comparison: u64 =
        db.query_row("SELECT COUNT(*) FROM newer WHERE status='02'", [], |r| {
            r.get(0)
        })?;
    let distinct_companies_base = db.query_row(
        "SELECT COUNT(DISTINCT substr(cnpj14, 1, 8)) FROM base WHERE status='02'",
        [],
        |row| row.get(0),
    )?;
    let distinct_companies_comparison = db.query_row(
        "SELECT COUNT(DISTINCT substr(cnpj14, 1, 8)) FROM newer WHERE status='02'",
        [],
        |row| row.get(0),
    )?;
    if active_base != base.gold_active || active_comparison != comparison.gold_active {
        bail!(
            "Silver active totals do not reconcile with the matching Gold snapshots: base {active_base}/{}; comparison {active_comparison}/{}",
            base.gold_active,
            comparison.gold_active
        )
    }
    let expected_classified = base_rows + comparison_rows - intersection;
    let actual_classified = db.query_row("SELECT COUNT(*) FROM differences", [], |row| {
        row.get::<_, u64>(0)
    })?;
    if actual_classified != expected_classified {
        bail!(
            "comparison categories do not reconcile: classified {actual_classified}, expected {expected_classified}"
        )
    }

    let details = staging.join("fato_variacao_estabelecimentos.parquet");
    let aggregates = staging.join("agregados_variacao_estabelecimentos.parquet");
    let output = super::output::write_outputs(
        &db,
        &details,
        &aggregates,
        base_period,
        comparison_period,
        &base.silver_run_id,
        &comparison.silver_run_id,
        &run_id,
    )?;
    let category_counts = output.category_counts;
    let aggregate_summary = output.aggregate;
    if aggregate_summary.classified_keys != actual_classified
        || aggregate_summary.active_base != active_base
        || aggregate_summary.active_comparison != active_comparison
    {
        bail!("Parquet aggregate totals do not reconcile with the comparison rows")
    }
    let report = ComparisonReport {
        comparison_run_id: run_id.clone(),
        base_period: base_period.into(),
        comparison_period: comparison_period.into(),
        base_silver_run_id: base.silver_run_id.clone(),
        comparison_silver_run_id: comparison.silver_run_id.clone(),
        base_gold_run_id: base.gold_run_id.clone(),
        comparison_gold_run_id: comparison.gold_run_id.clone(),
        base_rows,
        comparison_rows,
        base_total,
        comparison_total,
        intersection,
        only_base,
        only_comparison,
        base_invalid,
        comparison_invalid,
        active_base,
        active_comparison,
        active_variation_absolute: super::output::absolute_variation(
            active_base,
            active_comparison,
        )?,
        active_variation_percent: super::output::percentage_variation(
            active_base,
            active_comparison,
        ),
        distinct_companies_base,
        distinct_companies_comparison,
        company_variation_absolute: super::output::absolute_variation(
            distinct_companies_base,
            distinct_companies_comparison,
        )?,
        company_variation_percent: super::output::percentage_variation(
            distinct_companies_base,
            distinct_companies_comparison,
        ),
        cnae_dimension_base: base.cnae_dimension.clone(),
        cnae_dimension_comparison: comparison.cnae_dimension.clone(),
        active_rows_with_cnae_classification_base: base.gold_active - base.cnae_unmapped_active,
        active_rows_with_cnae_classification_comparison: comparison.gold_active
            - comparison.cnae_unmapped_active,
        cnae_classification_coverage_percent_base: coverage_percent(
            base.gold_active - base.cnae_unmapped_active,
            base.gold_active,
        ),
        cnae_classification_coverage_percent_comparison: coverage_percent(
            comparison.gold_active - comparison.cnae_unmapped_active,
            comparison.gold_active,
        ),
        municipality_mapping_base: base.municipality_mapping.clone(),
        municipality_mapping_comparison: comparison.municipality_mapping.clone(),
        active_rows_with_municipality_mapping_base: base.gold_active
            - base.municipality_pending_active,
        active_rows_with_municipality_mapping_comparison: comparison.gold_active
            - comparison.municipality_pending_active,
        municipality_mapping_coverage_percent_base: coverage_percent(
            base.gold_active - base.municipality_pending_active,
            base.gold_active,
        ),
        municipality_mapping_coverage_percent_comparison: coverage_percent(
            comparison.gold_active - comparison.municipality_pending_active,
            comparison.gold_active,
        ),
        category_counts,
        code_version: env!("CARGO_PKG_VERSION").into(),
        rules_version: RULES_VERSION.into(),
        status: "validated".into(),
        publication_error: None,
        details_path: details.display().to_string(),
        aggregates_path: aggregates.display().to_string(),
        base_quarantine_path: staging.join("quarantine_base.jsonl").display().to_string(),
        comparison_quarantine_path: staging
            .join("quarantine_comparison.jsonl")
            .display()
            .to_string(),
    };
    let details_hash = hash_file(&details)?;
    let aggregate_hash = hash_file(&aggregates)?;
    let manifest = serde_json::json!({
        "comparison_run_id": run_id,
        "base_period": base_period,
        "comparison_period": comparison_period,
        "base_silver_run_id": base.silver_run_id,
        "comparison_silver_run_id": comparison.silver_run_id,
        "base_gold_run_id": base.gold_run_id,
        "comparison_gold_run_id": comparison.gold_run_id,
        "base_silver_manifest_sha256": base.silver_manifest_sha256,
        "comparison_silver_manifest_sha256": comparison.silver_manifest_sha256,
        "base_gold_manifest_sha256": base.gold_manifest_sha256,
        "comparison_gold_manifest_sha256": comparison.gold_manifest_sha256,
        "base_silver_schema_version": base.silver_schema_version,
        "comparison_silver_schema_version": comparison.silver_schema_version,
        "base_gold_schema_version": base.gold_schema_version,
        "comparison_gold_schema_version": comparison.gold_schema_version,
        "base_bronze_inputs": base.bronze_inputs,
        "comparison_bronze_inputs": comparison.bronze_inputs,
        "cnae_dimension_base": base.cnae_dimension,
        "cnae_dimension_comparison": comparison.cnae_dimension,
        "cnae_unmapped_active_base": base.cnae_unmapped_active,
        "cnae_unmapped_active_comparison": comparison.cnae_unmapped_active,
        "municipality_mapping_base": base.municipality_mapping,
        "municipality_mapping_comparison": comparison.municipality_mapping,
        "municipality_pending_active_base": base.municipality_pending_active,
        "municipality_pending_active_comparison": comparison.municipality_pending_active,
        "classification_basis": "source_codes_only",
        "code_version": env!("CARGO_PKG_VERSION"),
        "rules_version": RULES_VERSION,
        "details_sha256": details_hash,
        "aggregates_sha256": aggregate_hash,
        "status": "validated"
    });
    std::fs::write(
        staging.join("comparison_manifest.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    drop(db);
    std::fs::remove_file(staging.join("comparison.sqlite"))?;
    let destination = lake
        .join("gold/comparison/cnpj/establishments")
        .join(format!("run={run_id}"));
    std::fs::create_dir_all(
        destination
            .parent()
            .context("comparison output has no parent")?,
    )?;
    std::fs::rename(&staging, &destination).context("promoting comparison artifacts")?;
    let mut final_report = report;
    final_report.details_path = destination
        .join("fato_variacao_estabelecimentos.parquet")
        .display()
        .to_string();
    final_report.aggregates_path = destination
        .join("agregados_variacao_estabelecimentos.parquet")
        .display()
        .to_string();
    final_report.base_quarantine_path = destination
        .join("quarantine_base.jsonl")
        .display()
        .to_string();
    final_report.comparison_quarantine_path = destination
        .join("quarantine_comparison.jsonl")
        .display()
        .to_string();
    let manifest_sha256 = hash_file(&destination.join("comparison_manifest.json"))?;
    let report_path = lake
        .join("reports/comparison/cnpj")
        .join(base_period)
        .join(format!("{comparison_period}_{run_id}.json"));
    std::fs::create_dir_all(
        report_path
            .parent()
            .context("comparison report has no parent")?,
    )?;
    let catalog = crate::services::catalog::open(&lake.join("catalog.sqlite"))?;
    persist_report(&catalog, &final_report, &report_path, &manifest_sha256)?;

    let publication_error = if !dry_run {
        match super::postgres::publish(
            super::postgres::ComparisonPublication {
                comparison_run_id: &final_report.comparison_run_id,
                base_period: &final_report.base_period,
                comparison_period: &final_report.comparison_period,
                base_silver_run_id: &final_report.base_silver_run_id,
                comparison_silver_run_id: &final_report.comparison_silver_run_id,
                base_gold_run_id: &final_report.base_gold_run_id,
                comparison_gold_run_id: &final_report.comparison_gold_run_id,
                code_version: &final_report.code_version,
                rules_version: &final_report.rules_version,
                manifest_sha256: &manifest_sha256,
            },
            &destination,
            aggregate_summary.rows,
        ) {
            Ok(()) => {
                final_report.status = "published".into();
                None
            }
            Err(error) => {
                final_report.status = "publication_failed".into();
                Some(error.to_string())
            }
        }
    } else {
        None
    };
    final_report.publication_error = publication_error.clone();
    persist_report(&catalog, &final_report, &report_path, &manifest_sha256)?;
    println!(
        "comparison {}: shared={}, active base={}, active comparison={}, report={}",
        final_report.status,
        final_report.intersection,
        final_report.active_base,
        final_report.active_comparison,
        report_path.display()
    );
    if let Some(error) = publication_error {
        bail!("comparison was validated but PostgreSQL publication failed: {error}")
    }
    Ok(())
}

fn resolve_snapshot(lake: &Path, period: &str) -> Result<Snapshot> {
    let publication = crate::config::Publication::parse(period)?;
    let bronze_layout = crate::lake::LakeLayout::new(lake.to_path_buf(), publication);
    let bronze_inputs = crate::services::bronze::verified_resources(&bronze_layout, lake, period)?;
    if bronze_inputs.len() != crate::domain::REQUIRED_RESOURCES.len() {
        bail!("Bronze is incomplete for {period}")
    }

    let silver_inputs = bronze_inputs
        .iter()
        .filter(|input| {
            input.name.starts_with("Empresas") || input.name.starts_with("Estabelecimentos")
        })
        .map(|input| (input.name.clone(), input.sha256.clone()))
        .collect::<std::collections::BTreeMap<_, _>>();
    if silver_inputs.len() != 20 {
        bail!("Bronze does not contain all 20 Silver source files for {period}")
    }

    let gold_pointer = super::postgres::active_gold_snapshot(period)?;
    let silver_dir = lake
        .join("silver/cnpj")
        .join(period)
        .join(format!("run={}", gold_pointer.silver_run_id));
    let manifest_path = silver_dir.join("silver_manifest.json");
    let manifest_bytes = std::fs::read(&manifest_path)
        .with_context(|| format!("published Silver manifest missing for {period}"))?;
    let manifest: serde_json::Value = serde_json::from_slice(&manifest_bytes)?;
    if manifest["status"] != "published"
        || manifest["publication"] != period
        || manifest["schema_version"] != "1"
    {
        bail!("published Silver manifest is incompatible for {period}")
    }
    let silver_run_id = manifest["silver_run_id"]
        .as_str()
        .context("Silver manifest missing run ID")?
        .to_owned();
    if silver_run_id != gold_pointer.silver_run_id {
        bail!("PostgreSQL Gold pointer and Silver manifest disagree for {period}")
    }
    verify_silver_bronze_lineage(&manifest, &silver_inputs, period)?;

    let gold_run_id = gold_pointer.gold_run_id;
    let gold = lake
        .join("gold/cnpj")
        .join(period)
        .join(format!("run={gold_run_id}"));
    let gold_manifest_path = gold.join("gold_manifest.json");
    let gold_manifest_bytes = std::fs::read(&gold_manifest_path)?;
    let gold_manifest: serde_json::Value = serde_json::from_slice(&gold_manifest_bytes)?;
    if gold_manifest["gold_run_id"] != gold_run_id
        || gold_manifest["publication"] != period
        || gold_manifest["silver_run_id"] != silver_run_id
        || gold_manifest["schema_version"] != "1"
        || gold_manifest["status"] != "validated"
        || hash_bytes(&gold_manifest_bytes) != gold_pointer.manifest_sha256
    {
        bail!("Gold manifest does not match active PostgreSQL snapshot for {period}")
    }
    let active = gold_manifest["active_cnpj14"]
        .as_u64()
        .context("Gold manifest missing active CNPJ count")?;
    let cnae_dimension = gold_manifest["cnae_dimension"]
        .as_str()
        .context("Gold manifest missing CNAE dimension status")?
        .to_owned();
    let municipality_mapping = gold_manifest["municipality_mapping"]
        .as_str()
        .context("Gold manifest missing municipality mapping status")?
        .to_owned();
    let cnae_unmapped_active = dimension_unmapped_count(
        &gold_manifest,
        "unmapped_cnae_rows",
        &cnae_dimension,
        "unavailable",
        active,
    )?;
    let municipality_pending_active = dimension_unmapped_count(
        &gold_manifest,
        "pending_municipality_rows",
        &municipality_mapping,
        "pending",
        active,
    )?;
    let parquet_hash = gold_manifest["parquet_sha256"]
        .as_str()
        .context("Gold manifest has no Parquet hash")?;
    let gold_parquet_bytes = gold_manifest["parquet_bytes"]
        .as_u64()
        .context("Gold manifest has no Parquet size")?;
    let gold_parquet = gold.join("fato_estabelecimentos_ativos.parquet");
    if !gold_parquet.is_file()
        || hash_file(&gold_parquet)? != parquet_hash
        || std::fs::metadata(&gold_parquet)?.len() != gold_parquet_bytes
    {
        bail!("published Gold Parquet failed hash validation for {period}")
    }
    let mut silver_rows = 0_u64;
    for artifact in manifest["artifacts"]
        .as_array()
        .context("Silver manifest has no artifacts")?
    {
        let relative = artifact["path"]
            .as_str()
            .context("bad Silver artifact path")?;
        let path = safe_artifact_path(&silver_dir, relative)?;
        let expected = artifact["sha256"].as_str().context("bad Silver hash")?;
        let size = artifact["size_bytes"]
            .as_u64()
            .context("bad Silver artifact size")?;
        if !path.is_file()
            || std::fs::metadata(&path)?.len() != size
            || hash_file(&path)? != expected
        {
            bail!("Silver artifact integrity failed: {}", path.display())
        }
        let parquet = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?;
        let artifact_rows = u64::try_from(parquet.metadata().file_metadata().num_rows())
            .context("Silver artifact has an invalid Parquet row count")?;
        silver_rows = silver_rows
            .checked_add(artifact_rows)
            .context("Silver artifact row count overflow")?;
    }
    Ok(Snapshot {
        period: period.into(),
        silver_run_id,
        gold_run_id,
        dir: silver_dir,
        gold_active: active,
        silver_rows,
        cnae_dimension,
        municipality_mapping,
        cnae_unmapped_active,
        municipality_pending_active,
        bronze_inputs: bronze_inputs
            .iter()
            .map(|input| {
                serde_json::json!({
                    "name": input.name,
                    "sha256": input.sha256,
                    "size_bytes": input.size_bytes,
                })
            })
            .collect(),
        silver_schema_version: manifest["schema_version"]
            .as_str()
            .context("Silver schema version missing")?
            .to_owned(),
        gold_schema_version: gold_manifest["schema_version"]
            .as_str()
            .context("Gold schema version missing")?
            .to_owned(),
        silver_manifest_sha256: hash_file(&manifest_path)?,
        gold_manifest_sha256: hash_bytes(&gold_manifest_bytes),
    })
}

fn verify_silver_bronze_lineage(
    silver_manifest: &serde_json::Value,
    bronze_inputs: &std::collections::BTreeMap<String, String>,
    period: &str,
) -> Result<()> {
    let declared = silver_manifest["input_hashes"]
        .as_array()
        .context("Silver manifest has no Bronze input hashes")?;
    if declared.len() != bronze_inputs.len() {
        bail!("Silver manifest does not cover all Bronze source files for {period}")
    }
    let mut declared_names = std::collections::BTreeSet::new();
    for input in declared {
        let name = input["name"]
            .as_str()
            .context("Silver input name missing")?;
        let hash = input["sha256"]
            .as_str()
            .context("Silver input hash missing")?;
        if !declared_names.insert(name) {
            bail!("Silver manifest repeats Bronze input {name} for {period}")
        }
        if bronze_inputs.get(name).map(String::as_str) != Some(hash) {
            bail!("Silver and Bronze lineage mismatch for {period}: {name}")
        }
    }
    if declared_names.len() != bronze_inputs.len() {
        bail!("Silver manifest omits Bronze source files for {period}")
    }
    Ok(())
}

fn dimension_unmapped_count(
    gold_manifest: &serde_json::Value,
    count_field: &str,
    dimension_status: &str,
    missing_status: &str,
    active_rows: u64,
) -> Result<u64> {
    let count = match gold_manifest[count_field].as_u64() {
        Some(count) => count,
        None if dimension_status == missing_status => active_rows,
        None => bail!("Gold manifest lacks {count_field} for {dimension_status} dimension"),
    };
    if count > active_rows {
        bail!("Gold manifest {count_field} exceeds active CNPJ count")
    }
    Ok(count)
}

fn coverage_percent(covered: u64, total: u64) -> Option<f64> {
    (total != 0).then(|| covered as f64 / total as f64 * 100.0)
}

pub(super) fn safe_artifact_path(root: &Path, relative: &str) -> Result<PathBuf> {
    let relative_path = Path::new(relative);
    if relative_path
        .components()
        .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        bail!("manifest artifact path is not a safe relative path: {relative}")
    }
    Ok(root.join(relative_path))
}

fn persist_report(
    catalog: &Connection,
    report: &ComparisonReport,
    report_path: &Path,
    manifest_sha256: &str,
) -> Result<()> {
    std::fs::write(report_path, serde_json::to_vec_pretty(report)?)?;
    let report_path_string = report_path.display().to_string();
    crate::services::catalog::record_comparison_run(
        catalog,
        &crate::services::catalog::ComparisonRunRecord {
            comparison_run_id: &report.comparison_run_id,
            base_period: &report.base_period,
            comparison_period: &report.comparison_period,
            base_silver_run_id: &report.base_silver_run_id,
            comparison_silver_run_id: &report.comparison_silver_run_id,
            base_gold_run_id: &report.base_gold_run_id,
            comparison_gold_run_id: &report.comparison_gold_run_id,
            code_version: &report.code_version,
            rules_version: &report.rules_version,
            status: &report.status,
            manifest_sha256,
            report_path: &report_path_string,
        },
    )?;
    Ok(())
}

fn hash_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    std::io::copy(&mut file, &mut ShaWriter(&mut hasher))?;
    Ok(format!("{:x}", hasher.finalize()))
}
fn hash_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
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
