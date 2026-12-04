use std::{fs::File, io::Read, path::Path};

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use std::time::Instant;
use tracing::info;
use zip::ZipArchive;

use super::catalog;
use crate::{domain::REQUIRED_RESOURCES, lake::LakeLayout};

pub fn promote(layout: &LakeLayout, lake_root: &Path, publication: &str) -> Result<usize> {
    let started = Instant::now();
    info!(event = "cnpj_bronze_promotion_started", publication);
    layout.initialize()?;
    let mut promoted = 0;
    for name in REQUIRED_RESOURCES {
        promote_resource(layout, lake_root, publication, name)?;
        promoted += 1;
    }
    info!(
        event = "cnpj_bronze_promotion_completed",
        publication,
        resources = promoted,
        elapsed_ms = started.elapsed().as_millis() as u64
    );
    Ok(promoted)
}

pub fn promote_resource(
    layout: &LakeLayout,
    lake_root: &Path,
    publication: &str,
    name: &str,
) -> Result<()> {
    if !REQUIRED_RESOURCES.contains(&name) {
        bail!("resource is not required for this CNPJ publication: {name}")
    }
    let connection = catalog::open(&layout.catalog_path())?;
    let partial = layout.staging_dir().join(format!("{name}.part"));
    let started = Instant::now();
    info!(
        event = "cnpj_bronze_resource_promotion_started",
        publication,
        resource = name
    );
    if !partial.is_file() {
        if let Some(existing) = catalog::bronze_object(&connection, publication, name)? {
            let path = lake_root.join(existing.path);
            if path.is_file()
                && std::fs::metadata(&path)?.len() == existing.size_bytes
                && hash_file(&path)? == existing.sha256
            {
                let entries = verify_zip(&path, name)?;
                info!(
                    event = "cnpj_bronze_resource_reused",
                    publication,
                    resource = name,
                    bytes = existing.size_bytes,
                    sha256 = existing.sha256,
                    zip_entries = entries
                );
                return Ok(());
            }
        }
        bail!(
            "required download partial is missing: {}",
            partial.display()
        )
    }
    let size = std::fs::metadata(&partial)?.len();
    let sha = hash_file(&partial)?;
    let entries = verify_zip(&partial, name).with_context(|| format!("validating ZIP {name}"))?;
    let object_dir = layout.bronze_dir().join(name).join(&sha);
    std::fs::create_dir_all(&object_dir)?;
    let destination = object_dir.join("original.zip");
    if destination.exists() {
        if std::fs::metadata(&destination)?.len() != size || hash_file(&destination)? != sha {
            bail!(
                "existing Bronze path does not match content hash: {}",
                destination.display()
            )
        }
        std::fs::remove_file(&partial)?
    } else {
        File::open(&partial)?.sync_all()?;
        std::fs::rename(&partial, &destination)
            .with_context(|| format!("promoting {name} atomically"))?;
    }
    let relative = destination
        .strip_prefix(lake_root)?
        .to_string_lossy()
        .to_string();
    catalog::record_bronze(
        &connection,
        publication,
        name,
        &sha,
        &relative,
        size,
        entries,
    )?;
    info!(
        event = "cnpj_bronze_resource_promoted",
        publication,
        resource = name,
        bytes = size,
        sha256 = sha,
        zip_entries = entries,
        elapsed_ms = started.elapsed().as_millis() as u64
    );
    Ok(())
}

pub fn verified_inputs(
    layout: &LakeLayout,
    lake_root: &Path,
    publication: &str,
    prefix: &str,
) -> Result<Vec<catalog::BronzeInput>> {
    let connection = catalog::open(&layout.catalog_path())?;
    let inputs = catalog::required_bronze_inputs(&connection, lake_root, publication, prefix)?;
    for input in &inputs {
        let physical_size = std::fs::metadata(&input.path)?.len();
        if physical_size != input.size_bytes || hash_file(&input.path)? != input.sha256 {
            bail!("Bronze integrity check failed for {}", input.name);
        }
        let entries = verify_zip(&input.path, &input.name)
            .with_context(|| format!("rechecking Bronze ZIP {}", input.name))?;
        info!(
            event = "cnpj_bronze_input_verified",
            publication,
            resource = input.name,
            bytes = input.size_bytes,
            sha256 = input.sha256,
            zip_entries = entries
        );
    }
    Ok(inputs)
}

pub fn verified_resources(
    layout: &LakeLayout,
    lake_root: &Path,
    publication: &str,
) -> Result<Vec<catalog::BronzeInput>> {
    let connection = catalog::open(&layout.catalog_path())?;
    let mut verified = Vec::with_capacity(REQUIRED_RESOURCES.len());
    info!(event = "cnpj_bronze_verification_started", publication);
    for name in REQUIRED_RESOURCES {
        let object = catalog::bronze_object(&connection, publication, name)?
            .with_context(|| format!("no promoted Bronze object for {name}"))?;
        let path = lake_root.join(&object.path);
        let size = std::fs::metadata(&path)?.len();
        if size != object.size_bytes || hash_file(&path)? != object.sha256 {
            bail!("integrity check failed for Bronze object {name}")
        }
        let entries = verify_zip(&path, name).with_context(|| format!("verifying ZIP {name}"))?;
        info!(
            event = "cnpj_bronze_resource_verified",
            publication,
            resource = name,
            bytes = object.size_bytes,
            sha256 = object.sha256,
            zip_entries = entries
        );
        verified.push(object);
    }
    info!(
        event = "cnpj_bronze_verification_completed",
        publication,
        resources = verified.len()
    );
    Ok(verified)
}

pub fn verify_all(layout: &LakeLayout, lake_root: &Path, publication: &str) -> Result<usize> {
    Ok(verified_resources(layout, lake_root, publication)?.len())
}

fn hash_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hash = Sha256::new();
    let mut buf = [0; 1024 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

fn verify_zip(path: &Path, resource: &str) -> Result<usize> {
    let started = Instant::now();
    info!(event = "cnpj_bronze_zip_verification_started", resource);
    let mut archive = ZipArchive::new(File::open(path)?)?;
    if archive.is_empty() {
        bail!("ZIP has no entries")
    }
    let count = archive.len();
    let mut uncompressed_bytes = 0u64;
    let mut next_progress_bytes = 100 * 1024 * 1024;
    for idx in 0..count {
        let mut entry = archive.by_index(idx)?;
        if entry.is_dir() {
            continue;
        }
        if entry.name().starts_with('/') || entry.name().split('/').any(|part| part == "..") {
            bail!("unsafe ZIP entry path")
        }
        let mut buffer = [0u8; 1024 * 1024];
        loop {
            let read = entry.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            uncompressed_bytes += read as u64;
            if uncompressed_bytes >= next_progress_bytes {
                info!(
                    event = "cnpj_bronze_zip_verification_progress",
                    resource, uncompressed_bytes
                );
                next_progress_bytes += 100 * 1024 * 1024;
            }
        }
    }
    info!(
        event = "cnpj_bronze_zip_verification_completed",
        resource,
        zip_entries = count,
        uncompressed_bytes,
        elapsed_ms = started.elapsed().as_millis() as u64
    );
    Ok(count)
}

#[cfg(test)]
mod tests {
    use std::{
        io::Write,
        path::PathBuf,
        time::{SystemTime, UNIX_EPOCH},
    };

    use super::*;
    use crate::config::Publication;
    use sha2::{Digest, Sha256};

    #[test]
    fn promotes_valid_zip_and_reuses_verified_bronze_object() -> Result<()> {
        let lake_root = test_lake_root("valid-zip");
        let layout = LakeLayout::new(&lake_root, Publication::parse("2026-11")?);
        layout.initialize()?;
        let partial = layout.staging_dir().join("Estabelecimentos0.zip.part");
        write_valid_zip(&partial)?;
        let expected_zip = std::fs::read(&partial)?;
        let expected_sha256 = format!("{:x}", Sha256::digest(&expected_zip));

        promote_resource(&layout, &lake_root, "2026-11", "Estabelecimentos0.zip")?;

        assert!(!partial.exists());
        let connection = catalog::open(&layout.catalog_path())?;
        let object = catalog::bronze_object(&connection, "2026-11", "Estabelecimentos0.zip")?
            .expect("promoted object should be recorded");
        assert_eq!(object.sha256, expected_sha256);
        let object_path = lake_root.join(object.path);
        assert!(object_path.is_file());
        assert_eq!(std::fs::read(&object_path)?, expected_zip);

        promote_resource(&layout, &lake_root, "2026-11", "Estabelecimentos0.zip")?;
        let row_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM bronze_object WHERE publication='2026-11'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(row_count, 1);

        drop(connection);
        std::fs::remove_dir_all(lake_root)?;
        Ok(())
    }

    #[test]
    fn invalid_zip_remains_in_staging_and_is_not_catalogued() -> Result<()> {
        let lake_root = test_lake_root("invalid-zip");
        let layout = LakeLayout::new(&lake_root, Publication::parse("2026-11")?);
        layout.initialize()?;
        let partial = layout.staging_dir().join("Empresas0.zip.part");
        std::fs::write(&partial, b"not a zip archive")?;

        let result = promote_resource(&layout, &lake_root, "2026-11", "Empresas0.zip");

        assert!(result.is_err());
        assert!(partial.is_file());
        let connection = catalog::open(&layout.catalog_path())?;
        assert!(catalog::bronze_object(&connection, "2026-11", "Empresas0.zip")?.is_none());

        drop(connection);
        std::fs::remove_dir_all(lake_root)?;
        Ok(())
    }

    fn write_valid_zip(path: &Path) -> Result<()> {
        let file = File::create(path)?;
        let mut archive = zip::ZipWriter::new(file);
        archive.start_file("data.csv", zip::write::SimpleFileOptions::default())?;
        archive.write_all(b"cnpj,status\n00000001000101,02\n")?;
        archive.finish()?;
        Ok(())
    }

    fn test_lake_root(name: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!("iris-bronze-{name}-{unique}"))
    }
}
