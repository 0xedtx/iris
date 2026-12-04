use std::path::Path;

use anyhow::Result;
use rusqlite::Connection;

use super::cnpj::ComparisonReport;

pub(super) fn persist_report(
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
