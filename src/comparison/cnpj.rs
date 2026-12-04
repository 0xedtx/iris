use std::{fs::File, path::Path};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use rusqlite::Connection;
use serde::Serialize;
use sha2::{Digest, Sha256};

pub(super) const RULES_VERSION: &str = "1";
#[derive(Debug, Serialize)]
pub(super) struct ComparisonReport {
    pub(super) comparison_run_id: String,
    pub(super) base_period: String,
    pub(super) comparison_period: String,
    pub(super) base_silver_run_id: String,
    pub(super) comparison_silver_run_id: String,
    pub(super) base_gold_run_id: String,
    pub(super) comparison_gold_run_id: String,
    pub(super) base_rows: u64,
    pub(super) comparison_rows: u64,
    pub(super) base_total: u64,
    pub(super) comparison_total: u64,
    pub(super) intersection: u64,
    pub(super) only_base: u64,
    pub(super) only_comparison: u64,
    pub(super) base_invalid: u64,
    pub(super) comparison_invalid: u64,
    pub(super) active_base: u64,
    pub(super) active_comparison: u64,
    pub(super) active_variation_absolute: i64,
    pub(super) active_variation_percent: Option<f64>,
    pub(super) distinct_companies_base: u64,
    pub(super) distinct_companies_comparison: u64,
    pub(super) company_variation_absolute: i64,
    pub(super) company_variation_percent: Option<f64>,
    pub(super) cnae_dimension_base: String,
    pub(super) cnae_dimension_comparison: String,
    pub(super) active_rows_with_cnae_classification_base: u64,
    pub(super) active_rows_with_cnae_classification_comparison: u64,
    pub(super) cnae_classification_coverage_percent_base: Option<f64>,
    pub(super) cnae_classification_coverage_percent_comparison: Option<f64>,
    pub(super) municipality_mapping_base: String,
    pub(super) municipality_mapping_comparison: String,
    pub(super) active_rows_with_municipality_mapping_base: u64,
    pub(super) active_rows_with_municipality_mapping_comparison: u64,
    pub(super) municipality_mapping_coverage_percent_base: Option<f64>,
    pub(super) municipality_mapping_coverage_percent_comparison: Option<f64>,
    pub(super) category_counts: serde_json::Value,
    pub(super) code_version: String,
    pub(super) rules_version: String,
    pub(super) status: String,
    pub(super) publication_error: Option<String>,
    pub(super) details_path: String,
    pub(super) aggregates_path: String,
    pub(super) base_quarantine_path: String,
    pub(super) comparison_quarantine_path: String,
}

pub fn run(lake: &Path, base_period: &str, comparison_period: &str, dry_run: bool) -> Result<()> {
    if base_period >= comparison_period {
        bail!("comparison period must be later than base period")
    }
    let base = super::snapshot::resolve_snapshot(lake, base_period)?;
    let comparison = super::snapshot::resolve_snapshot(lake, comparison_period)?;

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
        &super::output::OutputMetadata {
            base_period,
            comparison_period,
            base_silver_run_id: &base.silver_run_id,
            comparison_silver_run_id: &comparison.silver_run_id,
            comparison_run_id: &run_id,
        },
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
        cnae_classification_coverage_percent_base: super::snapshot::coverage_percent(
            base.gold_active - base.cnae_unmapped_active,
            base.gold_active,
        ),
        cnae_classification_coverage_percent_comparison: super::snapshot::coverage_percent(
            comparison.gold_active - comparison.cnae_unmapped_active,
            comparison.gold_active,
        ),
        municipality_mapping_base: base.municipality_mapping.clone(),
        municipality_mapping_comparison: comparison.municipality_mapping.clone(),
        active_rows_with_municipality_mapping_base: base.gold_active
            - base.municipality_pending_active,
        active_rows_with_municipality_mapping_comparison: comparison.gold_active
            - comparison.municipality_pending_active,
        municipality_mapping_coverage_percent_base: super::snapshot::coverage_percent(
            base.gold_active - base.municipality_pending_active,
            base.gold_active,
        ),
        municipality_mapping_coverage_percent_comparison: super::snapshot::coverage_percent(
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
    super::report::persist_report(&catalog, &final_report, &report_path, &manifest_sha256)?;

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
    super::report::persist_report(&catalog, &final_report, &report_path, &manifest_sha256)?;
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

pub(super) fn hash_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    std::io::copy(&mut file, &mut ShaWriter(&mut hasher))?;
    Ok(format!("{:x}", hasher.finalize()))
}
pub(super) fn hash_bytes(bytes: &[u8]) -> String {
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
