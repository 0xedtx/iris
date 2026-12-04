use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::Path,
};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::time::Instant;
use tracing::info;

use crate::{config::Publication, lake::CagedLayout};

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum ArtifactKind {
    Microdata,
    Layout,
    OfficialTable,
    Instruction,
}

impl ArtifactKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Microdata => "microdata",
            Self::Layout => "layout",
            Self::OfficialTable => "official_table",
            Self::Instruction => "instruction",
        }
    }
}

#[derive(Serialize)]
struct ArtifactMetadata<'a> {
    competence: &'a str,
    kind: &'a str,
    original_name: &'a str,
    source_url: &'a str,
    size_bytes: u64,
    sha256: &'a str,
    acquired_at: &'a str,
    adjustment_state: &'static str,
    layout_version: Option<&'a str>,
}

pub fn ingest(
    lake_root: &Path,
    competence: &str,
    source_file: &Path,
    source_url: &str,
    kind: ArtifactKind,
    layout_version: Option<&str>,
) -> Result<()> {
    let publication = Publication::parse(competence)?;
    if source_url.trim().is_empty() {
        bail!("--source-url must identify the official source or manual origin")
    }
    let original_name = source_file
        .file_name()
        .and_then(|name| name.to_str())
        .context("artifact path must have a UTF-8 filename")?;
    let started = Instant::now();
    let publication_name = publication.to_string();
    let kind_name = kind.as_str();
    info!(
        event = "caged_ingestion_started",
        competence = publication_name,
        artifact_kind = kind_name,
        artifact = original_name
    );
    let mut source = File::open(source_file)
        .with_context(|| format!("opening Caged artifact {}", source_file.display()))?;
    let mut hash = Sha256::new();
    let mut size_bytes = 0u64;
    let mut next_progress_bytes = 100 * 1024 * 1024;
    let mut buffer = vec![0u8; 1024 * 1024];
    let layout = CagedLayout::new(lake_root, publication.clone());
    layout.initialize()?;
    let staged_path = layout.bronze_dir().join(format!(".{original_name}.part"));
    let mut staged = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&staged_path)
        .with_context(|| format!("creating staging file {}", staged_path.display()))?;
    loop {
        let read = source.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        staged.write_all(&buffer[..read])?;
        hash.update(&buffer[..read]);
        size_bytes += read as u64;
        if size_bytes >= next_progress_bytes {
            info!(
                event = "caged_ingestion_progress",
                competence = publication_name,
                artifact_kind = kind_name,
                artifact = original_name,
                bytes_copied = size_bytes
            );
            next_progress_bytes += 100 * 1024 * 1024;
        }
    }
    staged.sync_all()?;
    drop(staged);

    let sha256 = format!("{:x}", hash.finalize());
    let artifact_dir = layout
        .bronze_dir()
        .join(kind_name)
        .join(safe_component(original_name))
        .join(&sha256);
    fs::create_dir_all(&artifact_dir)?;
    let artifact_path = artifact_dir.join("original");
    let mut reused = false;
    if artifact_path.exists() {
        if fs::metadata(&artifact_path)?.len() != size_bytes || hash_file(&artifact_path)? != sha256
        {
            bail!("existing immutable Caged artifact does not match its SHA-256")
        }
        fs::remove_file(&staged_path)?;
        reused = true;
    } else {
        fs::rename(&staged_path, &artifact_path)
            .with_context(|| format!("promoting Caged artifact {}", artifact_path.display()))?;
    }

    let acquired_at = Utc::now().to_rfc3339();
    let competence_name = publication.to_string();
    let metadata = ArtifactMetadata {
        competence: &competence_name,
        kind: kind_name,
        original_name,
        source_url,
        size_bytes,
        sha256: &sha256,
        acquired_at: &acquired_at,
        adjustment_state: "unknown",
        layout_version,
    };
    let metadata_path = artifact_dir.join("metadata.json");
    if !metadata_path.exists() {
        let temporary_metadata = artifact_dir.join("metadata.json.part");
        fs::write(&temporary_metadata, serde_json::to_vec_pretty(&metadata)?)?;
        File::open(&temporary_metadata)?.sync_all()?;
        fs::rename(temporary_metadata, metadata_path)?;
    }

    let relative_path = artifact_path
        .strip_prefix(lake_root)?
        .to_string_lossy()
        .into_owned();
    let connection = super::catalog::open(&layout.catalog_path())?;
    super::catalog::record_caged_artifact(
        &connection,
        &super::catalog::CagedArtifactRecord {
            competence: &competence_name,
            kind: kind_name,
            original_name,
            sha256: &sha256,
            relative_path: &relative_path,
            source_url,
            size_bytes,
            acquired_at: &acquired_at,
            layout_version,
        },
    )?;
    info!(
        event = "caged_ingestion_completed",
        competence = competence_name,
        artifact_kind = kind_name,
        artifact = original_name,
        bytes = size_bytes,
        sha256,
        reused,
        elapsed_ms = started.elapsed().as_millis() as u64
    );
    Ok(())
}

fn safe_component(filename: &str) -> String {
    filename
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-') {
                character
            } else {
                '_'
            }
        })
        .collect()
}

fn hash_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hash = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hash.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

#[cfg(test)]
mod tests;
