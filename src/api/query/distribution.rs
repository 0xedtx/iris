use anyhow::Result;
use postgres::{Client, types::ToSql};

use super::super::model::{DistributionRow, Filters};
use super::filters::filter_clause;

pub(in crate::api) fn load_distribution(
    client: &mut Client,
    gold_run_id: &str,
    group: GroupDimension,
    filters: &Filters,
    limit: i64,
    offset: i64,
) -> Result<(Vec<DistributionRow>, bool)> {
    let mut values: Vec<Box<dyn ToSql + Sync>> = vec![Box::new(gold_run_id.to_owned())];
    let where_clause = filter_clause(filters, &mut values);
    let limit_parameter = values.len() + 1;
    let offset_parameter = values.len() + 2;
    values.push(Box::new(limit + 1));
    values.push(Box::new(offset));
    let params: Vec<&(dyn ToSql + Sync)> = values.iter().map(Box::as_ref).collect();
    let sql = format!(
        "SELECT {code}::text, SUM(quantidade_estabelecimentos)::bigint, \
         CASE WHEN {mapped} THEN TRUE WHEN {known_unmapped} THEN FALSE ELSE NULL END, \
         {mapping_status} \
         FROM gold.fato_estabelecimentos_ativos \
         WHERE gold_run_id=$1 {where_clause} AND {code} IS NOT NULL \
         GROUP BY {code} \
         ORDER BY SUM(quantidade_estabelecimentos) DESC, {code} ASC \
         LIMIT ${limit_parameter} OFFSET ${offset_parameter}",
        code = group.column(),
        mapped = group.mapped_expression(),
        known_unmapped = group.known_unmapped_expression(),
        mapping_status = group.mapping_status_expression(),
    );
    client
        .query(&sql, &params)?
        .into_iter()
        .map(|row| {
            Ok(DistributionRow {
                code: row.get(0),
                description: None,
                active_establishments: row.get(1),
                mapped: row.get(2),
                mapping_status: row.get(3),
            })
        })
        .collect::<Result<Vec<_>>>()
        .map(|mut rows| {
            let has_more = rows.len() as i64 > limit;
            rows.truncate(limit as usize);
            (rows, has_more)
        })
}

#[derive(Debug, Clone, Copy)]
pub(in crate::api) enum GroupDimension {
    Uf,
    Municipality,
    CnaeSection,
    CnaeDivision,
    Cnae,
    Nature,
}

impl GroupDimension {
    pub(in crate::api) fn parse(value: &str) -> Option<Self> {
        match value {
            "uf" => Some(Self::Uf),
            "municipio" => Some(Self::Municipality),
            "cnae_section" => Some(Self::CnaeSection),
            "cnae_division" => Some(Self::CnaeDivision),
            "cnae" => Some(Self::Cnae),
            "natureza_juridica" => Some(Self::Nature),
            _ => None,
        }
    }

    pub(in crate::api) fn column(self) -> &'static str {
        match self {
            Self::Uf => "uf",
            Self::Municipality => "municipio_rfb",
            Self::CnaeSection => "cnae_secao",
            Self::CnaeDivision => "cnae_divisao",
            Self::Cnae => "cnae_principal",
            Self::Nature => "natureza_juridica",
        }
    }

    pub(in crate::api) fn mapped_expression(self) -> &'static str {
        match self {
            Self::Municipality => "BOOL_OR(codigo_ibge7 IS NOT NULL)",
            _ => "FALSE",
        }
    }

    pub(in crate::api) fn known_unmapped_expression(self) -> &'static str {
        match self {
            Self::Municipality => "BOOL_OR(status_mapeamento_municipio IS NOT NULL)",
            _ => "FALSE",
        }
    }

    pub(in crate::api) fn mapping_status_expression(self) -> &'static str {
        match self {
            Self::Municipality => "MAX(status_mapeamento_municipio)::text",
            _ => "NULL::text",
        }
    }
}
