use std::path::PathBuf;

use anyhow::{Context, Result};

#[derive(Debug, Clone)]
pub struct LakeLayout {
    root: PathBuf,
    publication: crate::config::Publication,
}

impl LakeLayout {
    pub fn new(root: impl Into<PathBuf>, publication: crate::config::Publication) -> Self {
        Self {
            root: root.into(),
            publication: publication.into(),
        }
    }

    pub fn initialize(&self) -> Result<()> {
        for path in [
            self.manifests_dir(),
            self.staging_dir(),
            self.bronze_dir(),
            self.quarantine_dir(),
            self.reports_dir(),
        ] {
            std::fs::create_dir_all(&path)
                .with_context(|| format!("creating lake directory {}", path.display()))?;
        }
        Ok(())
    }

    pub fn catalog_path(&self) -> PathBuf {
        self.root.join("catalog.sqlite")
    }
    pub fn manifests_dir(&self) -> PathBuf {
        self.root
            .join("manifests/cnpj")
            .join(self.publication.to_string())
    }
    pub fn staging_dir(&self) -> PathBuf {
        self.root
            .join("staging/cnpj")
            .join(self.publication.to_string())
    }
    pub fn bronze_dir(&self) -> PathBuf {
        self.root
            .join("bronze/cnpj")
            .join(self.publication.to_string())
    }
    pub fn quarantine_dir(&self) -> PathBuf {
        self.root
            .join("quarantine/cnpj")
            .join(self.publication.to_string())
    }
    pub fn reports_dir(&self) -> PathBuf {
        self.root
            .join("reports/cnpj")
            .join(self.publication.to_string())
    }
}

#[derive(Debug, Clone)]
pub struct CagedLayout {
    root: PathBuf,
    competence: crate::config::Publication,
}

impl CagedLayout {
    pub fn new(root: impl Into<PathBuf>, competence: crate::config::Publication) -> Self {
        Self {
            root: root.into(),
            competence,
        }
    }

    pub fn initialize(&self) -> Result<()> {
        let path = self.bronze_dir();
        std::fs::create_dir_all(&path)
            .with_context(|| format!("creating Caged lake directory {}", path.display()))
    }

    pub fn catalog_path(&self) -> PathBuf {
        self.root.join("catalog.sqlite")
    }

    pub fn bronze_dir(&self) -> PathBuf {
        self.root
            .join("bronze/caged")
            .join(self.competence.to_string())
    }
}
