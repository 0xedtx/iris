use std::path::PathBuf;

use anyhow::{Context, Result, bail};

pub const DEFAULT_PUBLICATION: &str = "2026-11";

#[derive(Debug, Clone)]
pub struct Settings {
    pub publication: Publication,
    pub lake: PathBuf,
}

impl Settings {
    pub fn new(publication: &str, lake: Option<PathBuf>) -> Result<Self> {
        let publication = Publication::parse(publication)?;
        let lake = lake
            .or_else(|| std::env::var_os("LAKE_ROOT").map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("./lake"));
        Ok(Self { publication, lake })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publication(String);

impl Publication {
    pub fn parse(value: &str) -> Result<Self> {
        let mut parts = value.split('-');
        let (Some(year), Some(month), None) = (parts.next(), parts.next(), parts.next()) else {
            bail!("publication must use YYYY-MM format");
        };
        if year.len() != 4
            || !year.bytes().all(|b| b.is_ascii_digit())
            || month.len() != 2
            || !month.bytes().all(|b| b.is_ascii_digit())
            || !(1..=12).contains(&month.parse::<u8>().unwrap_or_default())
        {
            bail!("publication must be a valid YYYY-MM value");
        }
        Ok(Self(value.to_owned()))
    }
}

impl std::fmt::Display for Publication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

pub fn ensure_lake_root(path: &std::path::Path) -> Result<()> {
    std::fs::create_dir_all(path).with_context(|| format!("creating lake root {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::Publication;

    #[test]
    fn parses_and_formats_valid_publications() {
        for value in ["2026-01", "2026-11", "2026-12"] {
            let publication = Publication::parse(value).unwrap();
            assert_eq!(publication.to_string(), value);
        }
    }

    #[test]
    fn rejects_invalid_publication_values() {
        for value in [
            "2026-00",
            "2026-13",
            "2026-1",
            "26-01",
            "2026-01-01",
            "abcd-01",
        ] {
            assert!(Publication::parse(value).is_err(), "accepted {value}");
        }
    }
}
