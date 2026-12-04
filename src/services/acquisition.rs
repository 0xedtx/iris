use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
};

use anyhow::{Context, Result, bail};
use reqwest::blocking::{Client, Response};
use std::time::Instant;
use tracing::{info, warn};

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
    let started = Instant::now();
    info!(
        event = "cnpj_download_started",
        publication,
        resources = selected.len()
    );
    for resource in &selected {
        download_resource(&client, layout, resource)?;
        super::bronze::promote_resource(layout, lake_root, publication, &resource.name)?;
    }
    info!(
        event = "cnpj_download_completed",
        publication,
        resources = selected.len(),
        elapsed_ms = started.elapsed().as_millis() as u64
    );
    Ok(selected.len())
}

fn download_resource(
    client: &Client,
    layout: &LakeLayout,
    resource: &RemoteResource,
) -> Result<()> {
    let partial = layout.staging_dir().join(format!("{}.part", resource.name));
    let started = Instant::now();
    info!(
        event = "cnpj_resource_download_started",
        resource = resource.name,
        expected_bytes = resource.content_length.unwrap_or_default()
    );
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
        info!(
            event = "cnpj_download_attempt_started",
            resource = resource.name,
            attempt,
            resume_offset_bytes = offset
        );
        let response = match request.send() {
            Ok(r) => r,
            Err(error) => {
                if attempt == 5 {
                    warn!(
                        event = "cnpj_resource_download_failed",
                        resource = resource.name,
                        attempt,
                        failure_kind = request_error_kind(&error)
                    );
                    return Err(error).context(format!(
                        "download {} failed after five attempts",
                        resource.name
                    ));
                }
                warn!(
                    event = "cnpj_download_attempt_retry",
                    resource = resource.name,
                    attempt,
                    failure_kind = request_error_kind(&error)
                );
                retry_pause(attempt);
                continue;
            }
        };
        let status = response.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            if attempt == 5 {
                warn!(
                    event = "cnpj_resource_download_failed",
                    resource = resource.name,
                    attempt,
                    http_status = status.as_u16()
                );
                bail!("{} exhausted retries with HTTP {status}", resource.name)
            }
            warn!(
                event = "cnpj_download_attempt_retry",
                resource = resource.name,
                attempt,
                http_status = status.as_u16()
            );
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
                warn!(
                    event = "cnpj_resource_download_failed",
                    resource = resource.name,
                    attempt,
                    reason = "invalid_content_range"
                );
                bail!("invalid Content-Range for {}: {actual}", resource.name)
            }
            if let (Some(expected), Some(actual)) = (
                &resource.etag,
                response
                    .headers()
                    .get(reqwest::header::ETAG)
                    .and_then(|v| v.to_str().ok()),
            ) && expected != actual
            {
                warn!(
                    event = "cnpj_download_resume_restarted",
                    resource = resource.name,
                    attempt,
                    reason = "etag_changed"
                );
                File::create(&partial)?.sync_all()?;
                continue;
            }
            stream_response(response, &partial, true, &resource.name, attempt, offset)?;
        } else if status == reqwest::StatusCode::OK {
            stream_response(response, &partial, false, &resource.name, attempt, 0)?;
        } else {
            warn!(
                event = "cnpj_resource_download_failed",
                resource = resource.name,
                attempt,
                http_status = status.as_u16(),
                reason = "unexpected_http_status"
            );
            bail!("unexpected HTTP {status} downloading {}", resource.name)
        }
        let actual = std::fs::metadata(&partial)?.len();
        if let Some(expected) = resource.content_length
            && actual != expected
        {
            if actual < expected && attempt < 5 {
                warn!(
                    event = "cnpj_download_attempt_retry",
                    resource = resource.name,
                    attempt,
                    expected_bytes = expected,
                    actual_bytes = actual,
                    reason = "incomplete_download"
                );
                retry_pause(attempt);
                continue;
            }
            warn!(
                event = "cnpj_resource_download_failed",
                resource = resource.name,
                attempt,
                expected_bytes = expected,
                actual_bytes = actual,
                reason = "size_mismatch"
            );
            bail!(
                "size mismatch for {}: expected {expected}, got {actual}",
                resource.name
            )
        }
        File::open(&partial)?.sync_all()?;
        info!(
            event = "cnpj_resource_download_completed",
            resource = resource.name,
            bytes = actual,
            attempts = attempt,
            elapsed_ms = started.elapsed().as_millis() as u64
        );
        return Ok(());
    }
    bail!("download failed after five attempts: {}", resource.name)
}

fn request_error_kind(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connection"
    } else {
        "request"
    }
}

fn stream_response(
    mut response: Response,
    path: &Path,
    append: bool,
    resource: &str,
    attempt: u32,
    initial_bytes: u64,
) -> Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .append(append)
        .truncate(!append)
        .open(path)?;
    let mut buffer = [0u8; 1024 * 1024];
    let mut received_bytes = 0u64;
    let mut next_progress_bytes = (initial_bytes / (100 * 1024 * 1024) + 1) * (100 * 1024 * 1024);
    loop {
        let read = response.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        file.write_all(&buffer[..read])?;
        received_bytes += read as u64;
        let downloaded_bytes = initial_bytes + received_bytes;
        if downloaded_bytes >= next_progress_bytes {
            info!(
                event = "cnpj_resource_download_progress",
                resource, attempt, downloaded_bytes
            );
            next_progress_bytes += 100 * 1024 * 1024;
        }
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
