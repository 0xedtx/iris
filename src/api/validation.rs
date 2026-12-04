use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;

use super::{
    MAX_LIMIT,
    model::{ApiError, Filters},
};

pub(super) fn validate_filters(filters: &Filters, request_id: &str) -> Result<(), ApiError> {
    if let Some(uf) = filters.uf.as_deref()
        && !["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"].contains(&uf)
    {
        return Err(ApiError::invalid_filter(request_id));
    }
    if filters
        .municipio
        .as_deref()
        .is_some_and(|code| !is_code(code, 1, 10))
        || filters.cnae_section.as_deref().is_some_and(|code| {
            code.len() != 1 || !code.bytes().all(|byte| byte.is_ascii_uppercase())
        })
        || filters
            .cnae_division
            .as_deref()
            .is_some_and(|code| !is_code(code, 2, 2))
        || filters
            .cnae
            .as_deref()
            .is_some_and(|code| !is_code(code, 7, 7))
        || filters
            .natureza_juridica
            .as_deref()
            .is_some_and(|code| !is_code(code, 4, 4))
    {
        return Err(ApiError::invalid_filter(request_id));
    }
    Ok(())
}

pub(super) fn validate_publication(value: Option<&str>, request_id: &str) -> Result<(), ApiError> {
    if value.is_some_and(|value| crate::config::Publication::parse(value).is_err()) {
        return Err(ApiError::invalid_request(request_id));
    }
    Ok(())
}

pub(super) fn is_code(value: &str, min: usize, max: usize) -> bool {
    (min..=max).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

pub(super) fn pagination(
    limit: Option<i64>,
    offset: Option<i64>,
    request_id: &str,
) -> Result<(i64, i64), ApiError> {
    let limit = limit.unwrap_or(100);
    let offset = offset.unwrap_or(0);
    if !(1..=MAX_LIMIT).contains(&limit) || !(0..=i64::MAX - MAX_LIMIT).contains(&offset) {
        return Err(ApiError::invalid_request(request_id));
    }
    Ok((limit, offset))
}

pub(super) fn request_id() -> String {
    static SEQUENCE: AtomicU64 = AtomicU64::new(1);
    format!(
        "req-{:x}-{:x}",
        Utc::now().timestamp_millis(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    )
}
