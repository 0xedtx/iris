use std::{
    fs::File,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::{
    cnpj::{hash_bytes, hash_file},
    postgres::active_gold_snapshot,
};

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

pub(super) fn resolve_snapshot(lake: &Path, period: &str) -> Result<Snapshot> {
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

    let gold_pointer = active_gold_snapshot(period)?;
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

pub(super) fn coverage_percent(covered: u64, total: u64) -> Option<f64> {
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
