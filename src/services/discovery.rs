use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use quick_xml::{Reader, events::Event};
use reqwest::{Method, blocking::Client};
use std::time::Instant;
use tracing::{info, warn};

use crate::{
    domain::{Manifest, REQUIRED_RESOURCES, RemoteResource},
    lake::LakeLayout,
};

pub const CNPJ_FOLDER: &str =
    "https://arquivos.receitafederal.gov.br/public.php/dav/files/YggdBLfdninEJX9/{publication}/";

#[derive(Default)]
struct DavEntry {
    href: Option<String>,
    content_length: Option<u64>,
    etag: Option<String>,
    last_modified: Option<String>,
}

pub fn discover(layout: &LakeLayout, publication: &str) -> Result<Manifest> {
    let started = Instant::now();
    info!(event = "cnpj_discovery_started", publication);
    layout.initialize()?;
    let folder_url = CNPJ_FOLDER.replace("{publication}", publication);
    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(120))
        .build()?;
    let response = client
        .request(Method::from_bytes(b"PROPFIND")?, &folder_url)
        .header("Depth", "1")
        .header("X-Requested-With", "XMLHttpRequest")
        .body("")
        .send()
        .context("sending CNPJ WebDAV PROPFIND")?;
    if response.status().as_u16() != 207 {
        warn!(
            event = "cnpj_discovery_failed",
            publication,
            status = response.status().as_u16()
        );
        bail!(
            "WebDAV discovery returned HTTP {}, expected 207",
            response.status()
        )
    }
    let body = response.bytes()?;
    let response_bytes = body.len();
    let mut reader = Reader::from_reader(body.as_ref());
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();
    let mut current: Option<DavEntry> = None;
    let mut field: Option<String> = None;
    let mut entries = Vec::new();
    loop {
        match reader.read_event_into(&mut buf)? {
            Event::Start(e) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if name == "response" {
                    current = Some(DavEntry::default())
                }
                if ["href", "getcontentlength", "getetag", "getlastmodified"]
                    .contains(&name.as_str())
                {
                    field = Some(name)
                }
            }
            Event::Text(t) => {
                if let (Some(entry), Some(name)) = (current.as_mut(), field.as_deref()) {
                    let value = t.unescape()?.into_owned();
                    match name {
                        "href" => entry.href = Some(value),
                        "getcontentlength" => entry.content_length = value.parse().ok(),
                        "getetag" => entry.etag = Some(value),
                        "getlastmodified" => entry.last_modified = Some(value),
                        _ => {}
                    }
                }
            }
            Event::End(e) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if ["href", "getcontentlength", "getetag", "getlastmodified"]
                    .contains(&name.as_str())
                {
                    field = None
                }
                if name == "response"
                    && let Some(entry) = current.take()
                {
                    entries.push(entry)
                }
            }
            Event::Eof => break,
            _ => {}
        }
        buf.clear();
    }
    let expected: HashSet<_> = REQUIRED_RESOURCES.into_iter().collect();
    let mut found = HashMap::new();
    for entry in entries {
        let Some(href) = entry.href else { continue };
        let url = reqwest::Url::parse(&folder_url)?
            .join(&href)
            .with_context(|| format!("invalid WebDAV href {href}"))?;
        let name = url
            .path_segments()
            .and_then(Iterator::last)
            .unwrap_or("")
            .to_owned();
        if !expected.contains(name.as_str()) {
            continue;
        }
        if found.contains_key(&name) {
            bail!("duplicate WebDAV resource: {name}")
        }
        if entry.content_length.is_none() {
            bail!("missing/invalid getcontentlength for {name}")
        };
        found.insert(
            name.clone(),
            RemoteResource {
                name,
                url: url.to_string(),
                content_length: entry.content_length,
                etag: entry.etag,
                last_modified: entry.last_modified,
                required: true,
            },
        );
    }
    let missing: Vec<_> = REQUIRED_RESOURCES
        .iter()
        .filter(|name| !found.contains_key(**name))
        .copied()
        .collect();
    if !missing.is_empty() {
        bail!(
            "required CNPJ resources absent from WebDAV listing: {}",
            missing.join(", ")
        )
    }
    let resources = REQUIRED_RESOURCES
        .iter()
        .map(|name| found.remove(*name).expect("required names checked"))
        .collect();
    let latest_version = std::fs::read_dir(layout.manifests_dir())?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| entry.path().file_stem()?.to_str()?.parse::<u32>().ok())
        .max()
        .unwrap_or(0);
    let version = latest_version + 1;
    let manifest = Manifest {
        publication: publication.into(),
        folder_url,
        discovered_at: Utc::now().to_rfc3339(),
        version,
        resources,
    };
    std::fs::write(
        layout.manifests_dir().join(format!("{version}.json")),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    info!(
        event = "cnpj_discovery_completed",
        publication,
        manifest_version = version,
        resources = manifest.resources.len(),
        response_bytes,
        elapsed_ms = started.elapsed().as_millis() as u64
    );
    Ok(manifest)
}

pub fn current_manifest(layout: &LakeLayout) -> Result<Manifest> {
    let candidate = std::fs::read_dir(layout.manifests_dir())?
        .filter_map(|e| e.ok())
        .filter_map(|entry| {
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "json") {
                Some((path.file_stem()?.to_str()?.parse::<u32>().ok()?, path))
            } else {
                None
            }
        })
        .max_by_key(|(version, _)| *version)
        .map(|(_, path)| path)
        .context("no discovered manifest; run `cnpj discover` first")?;
    Ok(serde_json::from_slice(&std::fs::read(candidate)?)?)
}
