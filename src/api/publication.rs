use anyhow::Result;
use chrono::Utc;
use postgres::Client;

use super::{
    DATASET,
    model::{Coverage, CoverageStatus, DimensionMetadata, Filters, Meta, PublicationUnavailable},
};

#[derive(Debug, Clone)]
pub(super) struct Publication {
    pub(super) publication: String,
    pub(super) gold_run_id: String,
    pub(super) source: String,
    pub(super) universe: String,
    pub(super) published_at: String,
    pub(super) schema_version: String,
    pub(super) row_count: i64,
}

pub(super) fn selected_publication(
    client: &mut Client,
    requested: Option<&str>,
) -> Result<Publication> {
    let row = if let Some(publication) = requested {
        client.query_opt(
            &publication_query("AND p.publication = $2 ORDER BY p.published_at DESC LIMIT 1"),
            &[&DATASET, &publication],
        )?
    } else {
        client.query_opt(
            &publication_query("ORDER BY p.published_at DESC LIMIT 1"),
            &[&DATASET],
        )?
    };
    row.map(publication_from_row)
        .transpose()?
        .ok_or_else(|| anyhow::Error::new(PublicationUnavailable))
}

pub(super) fn active_publication_record(client: &mut Client) -> Result<Publication> {
    selected_publication(client, None)
}

pub(super) fn publication_query(suffix: &str) -> String {
    format!(
        "SELECT btrim(p.publication::text), p.gold_run_id, p.source, p.universe, \
         p.published_at::text, m.schema_version, m.row_count \
         FROM gold.dataset_publication p \
         JOIN gold.run_metadata m ON m.gold_run_id=p.gold_run_id AND m.status='published' \
         WHERE p.dataset=$1 {suffix}"
    )
}

pub(super) fn publication_from_row(row: postgres::Row) -> Result<Publication> {
    Ok(Publication {
        publication: row.get(0),
        gold_run_id: row.get(1),
        source: row.get(2),
        universe: row.get(3),
        published_at: row.get(4),
        schema_version: row.get(5),
        row_count: row.get(6),
    })
}

pub(super) fn load_coverage(client: &mut Client, gold_run_id: &str) -> Result<Coverage> {
    let row = client.query_one(
        "SELECT COUNT(*), \
         COUNT(*) FILTER (WHERE codigo_ibge7 IS NOT NULL), \
         COUNT(*) FILTER (WHERE cnae_secao IS NOT NULL), \
         COUNT(*) FILTER (WHERE cnae_divisao IS NOT NULL) \
         FROM gold.fato_estabelecimentos_ativos WHERE gold_run_id=$1",
        &[&gold_run_id],
    )?;
    let total_rows: i64 = row.get(0);
    let mapped_municipality: i64 = row.get(1);
    let mapped_section: i64 = row.get(2);
    let mapped_division: i64 = row.get(3);
    Ok(Coverage {
        region: "Nordeste",
        total_rows,
        municipality_mapping: coverage_status(total_rows, mapped_municipality),
        cnae_section: coverage_status(total_rows, mapped_section),
        cnae_division: coverage_status(total_rows, mapped_division),
    })
}

pub(super) fn coverage_status(total: i64, mapped: i64) -> CoverageStatus {
    let unmapped = total - mapped;
    let status = if mapped == 0 {
        "unavailable"
    } else if unmapped == 0 {
        "complete"
    } else {
        "partial"
    };
    CoverageStatus {
        status,
        mapped_rows: mapped,
        unmapped_rows: unmapped,
    }
}

pub(super) fn make_meta(
    publication: Publication,
    coverage: Coverage,
    filters_applied: Filters,
) -> Meta {
    Meta {
        publication: publication.publication,
        source: publication.source,
        universe: publication.universe,
        published_at: publication.published_at,
        generated_at: Utc::now().to_rfc3339(),
        gold_run_id: publication.gold_run_id,
        schema_version: publication.schema_version,
        coverage,
        filters_applied,
    }
}

pub(super) fn dimension_metadata(coverage: &Coverage) -> Vec<DimensionMetadata> {
    [
        ("uf", true, false),
        ("municipio_rfb", true, false),
        (
            "municipio_ibge",
            coverage.municipality_mapping.status != "unavailable",
            false,
        ),
        (
            "cnae_section",
            coverage.cnae_section.status != "unavailable",
            false,
        ),
        (
            "cnae_division",
            coverage.cnae_division.status != "unavailable",
            false,
        ),
        ("cnae_principal", true, false),
        ("natureza_juridica", true, false),
    ]
    .into_iter()
    .map(
        |(name, available, description_available)| DimensionMetadata {
            name,
            available,
            description_available,
        },
    )
    .collect()
}
