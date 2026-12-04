use serde::Serialize;

use super::request::Filters;

#[derive(Debug, Serialize)]
pub(in crate::api) struct Coverage {
    pub(in crate::api) region: &'static str,
    pub(in crate::api) total_rows: i64,
    pub(in crate::api) municipality_mapping: CoverageStatus,
    pub(in crate::api) cnae_section: CoverageStatus,
    pub(in crate::api) cnae_division: CoverageStatus,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct CoverageStatus {
    pub(in crate::api) status: &'static str,
    pub(in crate::api) mapped_rows: i64,
    pub(in crate::api) unmapped_rows: i64,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct Meta {
    pub(in crate::api) publication: String,
    pub(in crate::api) source: String,
    pub(in crate::api) universe: String,
    pub(in crate::api) published_at: String,
    pub(in crate::api) generated_at: String,
    pub(in crate::api) gold_run_id: String,
    pub(in crate::api) schema_version: String,
    pub(in crate::api) coverage: Coverage,
    pub(in crate::api) filters_applied: Filters,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct Page {
    pub(in crate::api) limit: i64,
    pub(in crate::api) offset: i64,
    pub(in crate::api) next_offset: Option<i64>,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct DistributionRow {
    pub(in crate::api) code: String,
    pub(in crate::api) description: Option<String>,
    pub(in crate::api) active_establishments: i64,
    pub(in crate::api) mapped: Option<bool>,
    pub(in crate::api) mapping_status: Option<String>,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct DistributionResponse {
    pub(in crate::api) data: Vec<DistributionRow>,
    pub(in crate::api) meta: Meta,
    pub(in crate::api) page: Page,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct EstablishmentRow {
    pub(in crate::api) uf: String,
    pub(in crate::api) municipio_rfb: String,
    pub(in crate::api) municipio_ibge: Option<String>,
    pub(in crate::api) municipality_mapping_status: String,
    pub(in crate::api) cnae_section: Option<String>,
    pub(in crate::api) cnae_division: Option<String>,
    pub(in crate::api) cnae: String,
    pub(in crate::api) cnae_description: Option<String>,
    pub(in crate::api) natureza_juridica: String,
    pub(in crate::api) natureza_description: Option<String>,
    pub(in crate::api) active_establishments: i64,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct TableResponse {
    pub(in crate::api) data: Vec<EstablishmentRow>,
    pub(in crate::api) meta: Meta,
    pub(in crate::api) page: Page,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct FilterOption {
    pub(in crate::api) code: String,
    pub(in crate::api) description: Option<String>,
    pub(in crate::api) mapping_status: Option<String>,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct FilterValues {
    pub(in crate::api) uf: Vec<FilterOption>,
    pub(in crate::api) municipio: Vec<FilterOption>,
    pub(in crate::api) cnae_section: Vec<FilterOption>,
    pub(in crate::api) cnae_division: Vec<FilterOption>,
    pub(in crate::api) cnae: Vec<FilterOption>,
    pub(in crate::api) natureza_juridica: Vec<FilterOption>,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct FiltersResponse {
    pub(in crate::api) data: FilterValues,
    pub(in crate::api) meta: Meta,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct ActivePublicationResponse {
    pub(in crate::api) data: PublicationSummary,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct PublicationSummary {
    pub(in crate::api) publication: String,
    pub(in crate::api) dataset: &'static str,
    pub(in crate::api) status: &'static str,
    pub(in crate::api) gold_run_id: String,
    pub(in crate::api) source: String,
    pub(in crate::api) universe: String,
    pub(in crate::api) published_at: String,
    pub(in crate::api) schema_version: String,
    pub(in crate::api) row_count: i64,
    pub(in crate::api) coverage: Coverage,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct MetadataResponse {
    pub(in crate::api) data: Metadata,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct Metadata {
    pub(in crate::api) api_version: &'static str,
    pub(in crate::api) dataset: &'static str,
    pub(in crate::api) measure: &'static str,
    pub(in crate::api) source: String,
    pub(in crate::api) universe: String,
    pub(in crate::api) publication: String,
    pub(in crate::api) published_at: String,
    pub(in crate::api) gold_run_id: String,
    pub(in crate::api) schema_version: String,
    pub(in crate::api) row_count: i64,
    pub(in crate::api) dimensions: Vec<DimensionMetadata>,
    pub(in crate::api) coverage: Coverage,
}

#[derive(Debug, Serialize)]
pub(in crate::api) struct DimensionMetadata {
    pub(in crate::api) name: &'static str,
    pub(in crate::api) available: bool,
    pub(in crate::api) description_available: bool,
}
