use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub(in crate::api) struct Filters {
    pub(in crate::api) uf: Option<String>,
    pub(in crate::api) municipio: Option<String>,
    pub(in crate::api) cnae_section: Option<String>,
    pub(in crate::api) cnae_division: Option<String>,
    pub(in crate::api) cnae: Option<String>,
    pub(in crate::api) natureza_juridica: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct PublicationQuery {
    pub(in crate::api) publication: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct FiltersQuery {
    pub(in crate::api) publication: Option<String>,
    #[serde(flatten)]
    pub(in crate::api) filters: Filters,
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct DistributionQuery {
    pub(in crate::api) publication: Option<String>,
    pub(in crate::api) group_by: String,
    pub(in crate::api) limit: Option<i64>,
    pub(in crate::api) offset: Option<i64>,
    #[serde(flatten)]
    pub(in crate::api) filters: Filters,
}

#[derive(Debug, Deserialize)]
pub(in crate::api) struct TableQuery {
    pub(in crate::api) publication: Option<String>,
    pub(in crate::api) limit: Option<i64>,
    pub(in crate::api) offset: Option<i64>,
    pub(in crate::api) order_by: Option<String>,
    pub(in crate::api) order: Option<String>,
    #[serde(flatten)]
    pub(in crate::api) filters: Filters,
}
