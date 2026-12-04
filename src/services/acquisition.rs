use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
};

use anyhow::{Context, Result, bail};
use reqwest::blocking::{Client, Response};

use crate::{
    domain::{RemoteResource, ResourceName},
    lake::LakeLayout,
};

pub fn download(
    layout: &LakeLayout,
    lake_root: &Path,
    publication: &str,
    only: Option<&str>,
    all: bool,
) -> Result<usize> {
    if only.is_none() && !all {
        bail!("download requires --only <arquivo.zip> or --all")
    }
    let manifest = super::discovery::current_manifest(layout)?;
    if manifest.publication != publication {
        bail!("manifest publication does not match requested publication")
    }
    let selected: Vec<&RemoteResource> = if let Some(name) = only {
        let name = ResourceName::parse(name)?;
        manifest
            .resources
            .iter()
            .filter(|r| r.name == name.as_str())
            .collect()
    } else {
        manifest.resources.iter().collect()
    };
    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(900))
        .build()?;
    for resource in &selected {
        download_resource(&client, layout, resource)?;
        super::bronze::promote_resource(layout, lake_root, publication, &resource.name)?;
    }
    println!(
        "downloaded and promoted {} CNPJ ZIP(s) to Bronze",
        selected.len()
    );
    Ok(selected.len())
}

fn download_resource(
    client: &Client,
    layout: &LakeLayout,
    resource: &RemoteResource,
) -> Result<()> {
    let partial = layout.staging_dir().join(format!("{}.part", resource.name));
    for attempt in 1..=5 {
        let offset = if partial.exists() {
            std::fs::metadata(&partial)?.len()
        } else {
            0
        };
        let mut request = client.get(&resource.url);
        if offset > 0 {
            request = request.header(reqwest::header::RANGE, format!("bytes={offset}-"));
            if let Some(etag) = &resource.etag {
                request = request.header(reqwest::header::IF_RANGE, etag);
            }
        }
        let response = match request.send() {
            Ok(r) => r,
            Err(error) => {
                if attempt == 5 {
                    return Err(error).context(format!(
                        "download {} failed after five attempts",
                        resource.name
                    ));
                }
                retry_pause(attempt);
                continue;
            }
        };
        let status = response.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            if attempt == 5 {
                bail!("{} exhausted retries with HTTP {status}", resource.name)
            }
            retry_pause(attempt);
            continue;
        }
        if offset > 0 && status == reqwest::StatusCode::PARTIAL_CONTENT {
            let expected_prefix = format!("bytes {offset}-");
            let actual = response
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if !actual.starts_with(&expected_prefix) {
                bail!("invalid Content-Range for {}: {actual}", resource.name)
            }
            if let (Some(expected), Some(actual)) = (
                &resource.etag,
                response
                    .headers()
                    .get(reqwest::header::ETAG)
                    .and_then(|v| v.to_str().ok()),
            ) {
                if expected != actual {
                    File::create(&partial)?.sync_all()?;
                    continue;
                }
            }
            stream_response(response, &partial, true)?;
        } else if status == reqwest::StatusCode::OK {
            stream_response(response, &partial, false)?;
        } else {
            bail!("unexpected HTTP {status} downloading {}", resource.name)
        }
        let actual = std::fs::metadata(&partial)?.len();
        if let Some(expected) = resource.content_length {
            if actual != expected {
                if actual < expected && attempt < 5 {
                    retry_pause(attempt);
                    continue;
                }
                bail!(
                    "size mismatch for {}: expected {expected}, got {actual}",
                    resource.name
                )
            }
        }
        File::open(&partial)?.sync_all()?;
        return Ok(());
    }
    bail!("download failed after five attempts: {}", resource.name)
}

fn stream_response(mut response: Response, path: &Path, append: bool) -> Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .append(append)
        .truncate(!append)
        .open(path)?;
    let mut buffer = [0u8; 1024 * 1024];
    loop {
        let read = response.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        file.write_all(&buffer[..read])?;
    }
    file.flush()?;
    file.sync_all()?;
    Ok(())
}
fn retry_pause(attempt: u32) {
    std::thread::sleep(std::time::Duration::from_secs(
        (1u64 << attempt.min(5)) + ((attempt * 37) % 3) as u64,
    ));
}
