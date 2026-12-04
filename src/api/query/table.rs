use anyhow::Result;
use postgres::{Client, types::ToSql};

use super::super::model::{EstablishmentRow, Filters};
use super::filters::filter_clause;

pub(in crate::api) fn load_table(
    client: &mut Client,
    gold_run_id: &str,
    filters: &Filters,
    order: TableOrder,
    limit: i64,
    offset: i64,
) -> Result<(Vec<EstablishmentRow>, bool)> {
    let mut values: Vec<Box<dyn ToSql + Sync>> = vec![Box::new(gold_run_id.to_owned())];
    let where_clause = filter_clause(filters, &mut values);
    let limit_parameter = values.len() + 1;
    let offset_parameter = values.len() + 2;
    values.push(Box::new(limit + 1));
    values.push(Box::new(offset));
    let params: Vec<&(dyn ToSql + Sync)> = values.iter().map(Box::as_ref).collect();
    let sql = format!(
        "SELECT uf, municipio_rfb, codigo_ibge7::text, status_mapeamento_municipio, \
         cnae_secao, cnae_divisao, cnae_principal, natureza_juridica, \
         quantidade_estabelecimentos \
         FROM gold.fato_estabelecimentos_ativos WHERE gold_run_id=$1 {where_clause} \
         ORDER BY {} {}, uf ASC, municipio_rfb ASC, cnae_principal ASC, natureza_juridica ASC \
         LIMIT ${limit_parameter} OFFSET ${offset_parameter}",
        order.column(),
        order.direction(),
    );
    client
        .query(&sql, &params)?
        .into_iter()
        .map(|row| {
            Ok(EstablishmentRow {
                uf: row.get(0),
                municipio_rfb: row.get(1),
                municipio_ibge: row.get(2),
                municipality_mapping_status: row.get(3),
                cnae_section: row.get(4),
                cnae_division: row.get(5),
                cnae: row.get(6),
                cnae_description: None,
                natureza_juridica: row.get(7),
                natureza_description: None,
                active_establishments: row.get(8),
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
pub(in crate::api) struct TableOrder {
    column: &'static str,
    descending: bool,
}

impl TableOrder {
    pub(in crate::api) fn parse(column: Option<&str>, direction: Option<&str>) -> Option<Self> {
        let column = match column.unwrap_or("active_establishments") {
            "active_establishments" => "quantidade_estabelecimentos",
            "uf" => "uf",
            "municipio" => "municipio_rfb",
            "cnae" => "cnae_principal",
            "natureza_juridica" => "natureza_juridica",
            _ => return None,
        };
        let descending = match direction.unwrap_or("desc") {
            "asc" => false,
            "desc" => true,
            _ => return None,
        };
        Some(Self { column, descending })
    }

    pub(in crate::api) fn column(self) -> &'static str {
        self.column
    }

    pub(in crate::api) fn direction(self) -> &'static str {
        if self.descending { "DESC" } else { "ASC" }
    }
}
