use anyhow::Result;
use rusqlite::{Connection, params};

pub(in crate::comparison) fn insert_differences(db: &Connection) -> Result<()> {
    let mut query=db.prepare("SELECT b.cnpj14,b.status,b.uf,b.municipio,b.cnae,b.natureza,b.porte,n.status,n.uf,n.municipio,n.cnae,n.natureza,n.porte FROM base b LEFT JOIN newer n USING(cnpj14) UNION ALL SELECT n.cnpj14,NULL,NULL,NULL,NULL,NULL,NULL,n.status,n.uf,n.municipio,n.cnae,n.natureza,n.porte FROM newer n LEFT JOIN base b USING(cnpj14) WHERE b.cnpj14 IS NULL")?;
    let rows = query.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, Option<String>>(1)?,
            r.get::<_, Option<String>>(2)?,
            r.get::<_, Option<String>>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, Option<String>>(5)?,
            r.get::<_, Option<String>>(6)?,
            r.get::<_, Option<String>>(7)?,
            r.get::<_, Option<String>>(8)?,
            r.get::<_, Option<String>>(9)?,
            r.get::<_, Option<String>>(10)?,
            r.get::<_, Option<String>>(11)?,
            r.get::<_, Option<String>>(12)?,
        ))
    })?;
    let mut insert=db.prepare("INSERT INTO differences VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)")?;
    for row in rows {
        let v = row?;
        let changed = changed_fields(
            Attributes {
                uf: &v.2,
                municipality: &v.3,
                cnae: &v.4,
                legal_nature: &v.5,
                company_size: &v.6,
            },
            Attributes {
                uf: &v.8,
                municipality: &v.9,
                cnae: &v.10,
                legal_nature: &v.11,
                company_size: &v.12,
            },
            v.1.as_deref(),
            v.7.as_deref(),
        );
        let (active_base, active_newer) =
            (v.1.as_deref() == Some("02"), v.7.as_deref() == Some("02"));
        let category = classify(v.1.as_deref(), v.7.as_deref(), &changed);
        insert.execute(params![
            v.0,
            v.1,
            v.7,
            active_base as i32,
            active_newer as i32,
            category,
            changed.join(","),
            v.2,
            v.8,
            v.3,
            v.9,
            v.4,
            v.10,
            v.5,
            v.11,
            v.6,
            v.12
        ])?;
    }
    Ok(())
}

pub(super) fn classify(
    status_base: Option<&str>,
    status_new: Option<&str>,
    changed: &[&str],
) -> &'static str {
    match (status_base, status_new) {
        (Some(a), Some(b)) if a != b => "situacao_mudou",
        (Some(_), Some(_)) if !changed.is_empty() => "atributo_cadastral_mudou",
        (Some("02"), Some("02")) => "ativo_nas_duas",
        (Some(_), Some(_)) => "presente_nas_duas",
        (Some("02"), None) => "ativo_apenas_base",
        (Some(_), None) => "inativo_apenas_base",
        (None, Some("02")) => "ativo_apenas_comparacao",
        (None, Some(_)) => "inativo_apenas_comparacao",
        _ => "nao_comparavel",
    }
}
pub(super) struct Attributes<'a> {
    pub(super) uf: &'a Option<String>,
    pub(super) municipality: &'a Option<String>,
    pub(super) cnae: &'a Option<String>,
    pub(super) legal_nature: &'a Option<String>,
    pub(super) company_size: &'a Option<String>,
}

pub(super) fn changed_fields(
    base: Attributes<'_>,
    new: Attributes<'_>,
    status_base: Option<&str>,
    status_new: Option<&str>,
) -> Vec<&'static str> {
    let mut fields = Vec::new();
    if matches!((status_base, status_new), (Some(base), Some(new)) if base != new) {
        fields.push("situacao_cadastral")
    }
    if field_changed(base.uf, new.uf) {
        fields.push("territorio_uf")
    }
    if field_changed(base.municipality, new.municipality) {
        fields.push("territorio_municipio")
    }
    if field_changed(base.cnae, new.cnae) {
        fields.push("cnae")
    }
    if field_changed(base.legal_nature, new.legal_nature) {
        fields.push("natureza_juridica")
    }
    if field_changed(base.company_size, new.company_size) {
        fields.push("porte")
    }
    fields
}

fn field_changed(base: &Option<String>, comparison: &Option<String>) -> bool {
    matches!((base.as_deref(), comparison.as_deref()), (Some(base), Some(comparison)) if base != comparison)
}
