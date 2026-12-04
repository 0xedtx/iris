use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use rusqlite::{Connection, params};

#[derive(Debug, Clone)]
pub struct BronzeInput {
    pub name: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub path: PathBuf,
}

pub struct ComparisonRunRecord<'a> {
    pub comparison_run_id: &'a str,
    pub base_period: &'a str,
    pub comparison_period: &'a str,
    pub base_silver_run_id: &'a str,
    pub comparison_silver_run_id: &'a str,
    pub base_gold_run_id: &'a str,
    pub comparison_gold_run_id: &'a str,
    pub code_version: &'a str,
    pub rules_version: &'a str,
    pub status: &'a str,
    pub manifest_sha256: &'a str,
    pub report_path: &'a str,
}

pub(super) struct CagedArtifactRecord<'a> {
    pub(super) competence: &'a str,
    pub(super) kind: &'a str,
    pub(super) original_name: &'a str,
    pub(super) sha256: &'a str,
    pub(super) relative_path: &'a str,
    pub(super) source_url: &'a str,
    pub(super) size_bytes: u64,
    pub(super) acquired_at: &'a str,
    pub(super) layout_version: Option<&'a str>,
}

pub fn open(path: &Path) -> Result<Connection> {
    let connection =
        Connection::open(path).with_context(|| format!("opening catalog {}", path.display()))?;
    connection.execute_batch(
        "PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS bronze_object (
            publication TEXT NOT NULL, filename TEXT NOT NULL, sha256 TEXT NOT NULL,
            relative_path TEXT NOT NULL, size_bytes INTEGER NOT NULL,
            zip_entries INTEGER NOT NULL, crc_verified INTEGER NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('promoted','invalid')),
            promoted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY(publication, filename, sha256), UNIQUE(relative_path));",
    )?;
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS caged_artifact (
            competence TEXT NOT NULL,
            kind TEXT NOT NULL CHECK(kind IN ('microdata','layout','official_table','instruction')),
            original_name TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            relative_path TEXT NOT NULL,
            source_url TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            acquired_at TEXT NOT NULL,
            layout_version TEXT,
            integrity_state TEXT NOT NULL DEFAULT 'sha256_verified',
            adjustment_state TEXT NOT NULL DEFAULT 'unknown',
            PRIMARY KEY(competence, kind, original_name, sha256),
            UNIQUE(relative_path)
        );",
    )?;
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS comparison_run (
            comparison_run_id TEXT PRIMARY KEY,
            base_period TEXT NOT NULL,
            comparison_period TEXT NOT NULL,
            base_silver_run_id TEXT NOT NULL,
            comparison_silver_run_id TEXT NOT NULL,
            base_gold_run_id TEXT NOT NULL,
            comparison_gold_run_id TEXT NOT NULL,
            code_version TEXT NOT NULL,
            rules_version TEXT NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('validated','published','publication_failed')),
            manifest_sha256 TEXT NOT NULL,
            report_path TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CHECK(base_period < comparison_period)
        );",
    )?;
    Ok(connection)
}

pub(super) fn record_caged_artifact(
    connection: &Connection,
    artifact: &CagedArtifactRecord<'_>,
) -> Result<()> {
    connection.execute(
        "INSERT INTO caged_artifact (
            competence, kind, original_name, sha256, relative_path,
            source_url, size_bytes, acquired_at, layout_version
        ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
        ON CONFLICT(competence, kind, original_name, sha256) DO NOTHING",
        params![
            artifact.competence,
            artifact.kind,
            artifact.original_name,
            artifact.sha256,
            artifact.relative_path,
            artifact.source_url,
            artifact.size_bytes,
            artifact.acquired_at,
            artifact.layout_version,
        ],
    )?;
    Ok(())
}

pub fn record_comparison_run(connection: &Connection, run: &ComparisonRunRecord<'_>) -> Result<()> {
    connection.execute(
        "INSERT INTO comparison_run (
            comparison_run_id, base_period, comparison_period,
            base_silver_run_id, comparison_silver_run_id,
            base_gold_run_id, comparison_gold_run_id,
            code_version, rules_version, status, manifest_sha256, report_path
        ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)
        ON CONFLICT(comparison_run_id) DO UPDATE SET
            status=excluded.status,
            manifest_sha256=excluded.manifest_sha256,
            report_path=excluded.report_path",
        params![
            run.comparison_run_id,
            run.base_period,
            run.comparison_period,
            run.base_silver_run_id,
            run.comparison_silver_run_id,
            run.base_gold_run_id,
            run.comparison_gold_run_id,
            run.code_version,
            run.rules_version,
            run.status,
            run.manifest_sha256,
            run.report_path,
        ],
    )?;
    Ok(())
}

pub fn record_bronze(
    connection: &Connection,
    publication: &str,
    name: &str,
    sha256: &str,
    relative_path: &str,
    size: u64,
    entries: usize,
) -> Result<()> {
    connection.execute("INSERT OR IGNORE INTO bronze_object(publication,filename,sha256,relative_path,size_bytes,zip_entries,crc_verified,state) VALUES (?1,?2,?3,?4,?5,?6,1,'promoted')", params![publication,name,sha256,relative_path,size,entries])?;
    Ok(())
}

pub fn bronze_object(
    connection: &Connection,
    publication: &str,
    name: &str,
) -> Result<Option<BronzeInput>> {
    let mut statement=connection.prepare("SELECT filename,sha256,relative_path,size_bytes FROM bronze_object WHERE publication=?1 AND filename=?2 AND state='promoted' ORDER BY promoted_at DESC LIMIT 1")?;
    let mut rows = statement.query(params![publication, name])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    Ok(Some(BronzeInput {
        name: row.get(0)?,
        sha256: row.get(1)?,
        path: PathBuf::from(row.get::<_, String>(2)?),
        size_bytes: row.get(3)?,
    }))
}

pub fn required_bronze_inputs(
    connection: &Connection,
    lake: &Path,
    publication: &str,
    prefix: &str,
) -> Result<Vec<BronzeInput>> {
    let mut statement=connection.prepare("SELECT filename,sha256,relative_path,size_bytes FROM bronze_object WHERE publication=?1 AND filename GLOB ?2 AND state='promoted' ORDER BY filename")?;
    let rows = statement.query_map(params![publication, format!("{prefix}*.zip")], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, u64>(3)?,
        ))
    })?;
    let mut result = Vec::new();
    for row in rows {
        let (name, sha256, relative, size) = row?;
        let path = lake.join(relative);
        if !path.starts_with(lake) || !path.is_file() {
            anyhow::bail!("catalog Bronze object missing or outside lake: {name}");
        }
        result.push(BronzeInput {
            name,
            sha256,
            size_bytes: size,
            path,
        });
    }
    if result.len() != 10 {
        anyhow::bail!(
            "expected ten promoted {prefix} Bronze inputs for {publication}, found {}",
            result.len()
        );
    }
    Ok(result)
}
