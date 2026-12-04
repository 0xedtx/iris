use std::{fs::File, io::Read, path::Path};

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use zip::ZipArchive;

use super::catalog;
use crate::{domain::REQUIRED_RESOURCES, lake::LakeLayout};

pub fn promote(layout: &LakeLayout, lake_root: &Path, publication: &str) -> Result<usize> {
    layout.initialize()?;
    let mut promoted = 0;
    for name in REQUIRED_RESOURCES {
        promote_resource(layout, lake_root, publication, name)?;
        promoted += 1;
    }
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
    if !partial.is_file() {
        if let Some(existing) = catalog::bronze_object(&connection, publication, name)? {
            let path = lake_root.join(existing.path);
            if path.is_file()
                && std::fs::metadata(&path)?.len() == existing.size_bytes
                && hash_file(&path)? == existing.sha256
            {
                verify_zip(&path)?;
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
    let entries = verify_zip(&partial).with_context(|| format!("validating ZIP {name}"))?;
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
        verify_zip(&input.path).with_context(|| format!("rechecking Bronze ZIP {}", input.name))?;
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
    for name in REQUIRED_RESOURCES {
        let object = catalog::bronze_object(&connection, publication, name)?
            .with_context(|| format!("no promoted Bronze object for {name}"))?;
        let path = lake_root.join(&object.path);
        let size = std::fs::metadata(&path)?.len();
        if size != object.size_bytes || hash_file(&path)? != object.sha256 {
            bail!("integrity check failed for Bronze object {name}")
        }
        verify_zip(&path).with_context(|| format!("verifying ZIP {name}"))?;
        verified.push(object);
    }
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

fn verify_zip(path: &Path) -> Result<usize> {
    let mut archive = ZipArchive::new(File::open(path)?)?;
    if archive.is_empty() {
        bail!("ZIP has no entries")
    }
    let count = archive.len();
    for idx in 0..count {
        let mut entry = archive.by_index(idx)?;
        if entry.is_dir() {
            continue;
        }
        if entry.name().starts_with('/') || entry.name().split('/').any(|part| part == "..") {
            bail!("unsafe ZIP entry path")
        }
        std::io::copy(&mut entry, &mut std::io::sink())?;
    }
    Ok(count)
}
