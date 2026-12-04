use anyhow::{Result, bail};
use postgres::{Client, types::ToSql};

use super::super::model::{FilterOption, FilterValues, Filters, InvalidFilterValue};

pub(in crate::api) fn validate_filter_values(
    client: &mut Client,
    gold_run_id: &str,
    filters: &Filters,
) -> Result<()> {
    for (column, value) in [
        ("uf", filters.uf.as_ref()),
        ("municipio_rfb", filters.municipio.as_ref()),
        ("cnae_secao", filters.cnae_section.as_ref()),
        ("cnae_divisao", filters.cnae_division.as_ref()),
        ("cnae_principal", filters.cnae.as_ref()),
        ("natureza_juridica", filters.natureza_juridica.as_ref()),
    ] {
        let Some(value) = value else { continue };
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM gold.fato_estabelecimentos_ativos \
             WHERE gold_run_id=$1 AND {column}=$2)"
        );
        let exists: bool = client.query_one(&sql, &[&gold_run_id, value])?.get(0);
        if !exists {
            return Err(anyhow::Error::new(InvalidFilterValue));
        }
    }
    Ok(())
}

pub(in crate::api) fn load_filters(
    client: &mut Client,
    gold_run_id: &str,
    selected: &Filters,
) -> Result<FilterValues> {
    let uf = distinct_options(
        client,
        gold_run_id,
        "uf",
        "NULL::text",
        "NULL::text",
        selected,
    )?;
    let municipality = distinct_options(
        client,
        gold_run_id,
        "municipio_rfb",
        "NULL::text",
        "status_mapeamento_municipio",
        selected,
    )?;
    let section = distinct_options(
        client,
        gold_run_id,
        "cnae_secao",
        "NULL::text",
        "NULL::text",
        selected,
    )?;
    let division = distinct_options(
        client,
        gold_run_id,
        "cnae_divisao",
        "NULL::text",
        "NULL::text",
        selected,
    )?;
    let cnae = distinct_options(
        client,
        gold_run_id,
        "cnae_principal",
        "NULL::text",
        "NULL::text",
        selected,
    )?;
    let nature = distinct_options(
        client,
        gold_run_id,
        "natureza_juridica",
        "NULL::text",
        "NULL::text",
        selected,
    )?;
    Ok(FilterValues {
        uf,
        municipio: municipality,
        cnae_section: section,
        cnae_division: division,
        cnae,
        natureza_juridica: nature,
    })
}

pub(in crate::api) fn distinct_options(
    client: &mut Client,
    gold_run_id: &str,
    column: &str,
    description: &str,
    mapping_status: &str,
    selected: &Filters,
) -> Result<Vec<FilterOption>> {
    let allowed_columns = [
        "uf",
        "municipio_rfb",
        "cnae_secao",
        "cnae_divisao",
        "cnae_principal",
        "natureza_juridica",
    ];
    if !allowed_columns.contains(&column) {
        bail!("unsupported filter dimension")
    }
    let mut values: Vec<Box<dyn ToSql + Sync>> = vec![Box::new(gold_run_id.to_owned())];
    let where_clause = filter_clause_excluding(selected, &mut values, Some(column));
    let params: Vec<&(dyn ToSql + Sync)> = values.iter().map(Box::as_ref).collect();
    let statement = format!(
        "SELECT {column}::text, {description}, {mapping_status} \
         FROM gold.fato_estabelecimentos_ativos \
         WHERE gold_run_id=$1 {where_clause} AND {column} IS NOT NULL \
         GROUP BY {column}, {description}, {mapping_status} ORDER BY {column}"
    );
    client
        .query(&statement, &params)?
        .into_iter()
        .map(|row| {
            Ok(FilterOption {
                code: row.get(0),
                description: row.get(1),
                mapping_status: row.get(2),
            })
        })
        .collect()
}

pub(in crate::api) fn filter_clause(
    filters: &Filters,
    values: &mut Vec<Box<dyn ToSql + Sync>>,
) -> String {
    filter_clause_excluding(filters, values, None)
}

fn filter_clause_excluding(
    filters: &Filters,
    values: &mut Vec<Box<dyn ToSql + Sync>>,
    excluded_column: Option<&str>,
) -> String {
    let mut clauses = Vec::new();
    for (column, value) in [
        ("uf", filters.uf.as_ref()),
        ("municipio_rfb", filters.municipio.as_ref()),
        ("cnae_secao", filters.cnae_section.as_ref()),
        ("cnae_divisao", filters.cnae_division.as_ref()),
        ("cnae_principal", filters.cnae.as_ref()),
        ("natureza_juridica", filters.natureza_juridica.as_ref()),
    ] {
        if Some(column) != excluded_column
            && let Some(value) = value
        {
            values.push(Box::new(value.clone()));
            clauses.push(format!("AND {column} = ${}", values.len()));
        }
    }
    clauses.join(" ")
}
