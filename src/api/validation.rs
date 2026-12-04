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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::model::Filters;

    #[test]
    fn accepts_supported_filter_values() {
        let filters = Filters {
            uf: Some("AL".into()),
            municipio: Some("0001".into()),
            cnae_section: Some("C".into()),
            cnae_division: Some("62".into()),
            cnae: Some("6201501".into()),
            natureza_juridica: Some("2062".into()),
        };

        assert!(validate_filters(&filters, "test-request").is_ok());
    }

    #[test]
    fn rejects_invalid_filter_values() {
        let invalid_filters = [
            Filters {
                uf: Some("XX".into()),
                ..Filters::default()
            },
            Filters {
                municipio: Some("municipio!".into()),
                ..Filters::default()
            },
            Filters {
                cnae_section: Some("1".into()),
                ..Filters::default()
            },
            Filters {
                cnae_division: Some("6!".into()),
                ..Filters::default()
            },
            Filters {
                cnae: Some("62015' OR 1=1".into()),
                ..Filters::default()
            },
            Filters {
                natureza_juridica: Some("206".into()),
                ..Filters::default()
            },
        ];

        for filters in invalid_filters {
            let error = validate_filters(&filters, "test-request").unwrap_err();
            assert_eq!(error.code, "INVALID_FILTER");
        }
    }

    #[test]
    fn validates_publication_format() {
        assert!(validate_publication(Some("2026-11"), "test-request").is_ok());
        for invalid in ["2026-1", "2026-13", "2026-00", "2026-11-extra"] {
            let error = validate_publication(Some(invalid), "test-request").unwrap_err();
            assert_eq!(error.code, "INVALID_REQUEST");
        }
    }

    #[test]
    fn applies_pagination_defaults_and_rejects_out_of_range_values() {
        assert_eq!(pagination(None, None, "test-request").unwrap(), (100, 0));
        assert_eq!(
            pagination(Some(MAX_LIMIT), Some(20), "test-request").unwrap(),
            (500, 20)
        );

        for (limit, offset) in [
            (Some(0), None),
            (Some(MAX_LIMIT + 1), None),
            (None, Some(-1)),
        ] {
            let error = pagination(limit, offset, "test-request").unwrap_err();
            assert_eq!(error.code, "INVALID_REQUEST");
        }
    }

    #[test]
    fn request_ids_are_unique_and_have_the_expected_prefix() {
        let first = request_id();
        let second = request_id();

        assert!(first.starts_with("req-"));
        assert_ne!(first, second);
    }
}
