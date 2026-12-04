mod difference;
mod load;

use anyhow::Result;
use rusqlite::Connection;

pub(super) use difference::insert_differences;
pub(super) use load::load_snapshot;

pub(super) fn initialize_comparison_db(db: &Connection) -> Result<()> {
    db.execute_batch(
        "PRAGMA journal_mode=OFF;
         PRAGMA synchronous=OFF;
         CREATE TABLE base (
             cnpj14 TEXT PRIMARY KEY,
             status TEXT NOT NULL,
             uf TEXT NOT NULL,
             municipio TEXT NOT NULL,
             cnae TEXT NOT NULL,
             natureza TEXT NOT NULL,
             porte TEXT NOT NULL
         );
         CREATE TABLE newer (
             cnpj14 TEXT PRIMARY KEY,
             status TEXT NOT NULL,
             uf TEXT NOT NULL,
             municipio TEXT NOT NULL,
             cnae TEXT NOT NULL,
             natureza TEXT NOT NULL,
             porte TEXT NOT NULL
         );
         CREATE TABLE differences (
             cnpj14 TEXT PRIMARY KEY,
             status_base TEXT,
             status_newer TEXT,
             active_base INTEGER NOT NULL,
             active_newer INTEGER NOT NULL,
             category TEXT NOT NULL,
             changed_fields TEXT NOT NULL,
             uf_base TEXT,
             uf_newer TEXT,
             municipio_base TEXT,
             municipio_newer TEXT,
             cnae_base TEXT,
             cnae_newer TEXT,
             natureza_base TEXT,
             natureza_newer TEXT,
             porte_base TEXT,
             porte_newer TEXT
         );",
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
