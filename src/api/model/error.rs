use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;

#[derive(Debug)]
pub(in crate::api) struct ApiError {
    pub(in crate::api) status: StatusCode,
    pub(in crate::api) code: &'static str,
    pub(in crate::api) message: &'static str,
    pub(in crate::api) request_id: String,
}

#[derive(Serialize)]
pub(in crate::api) struct ErrorResponse {
    pub(in crate::api) error: ErrorBody,
}

#[derive(Serialize)]
pub(in crate::api) struct ErrorBody {
    pub(in crate::api) code: &'static str,
    pub(in crate::api) message: &'static str,
    pub(in crate::api) request_id: String,
}

#[derive(Debug)]
pub(in crate::api) struct InvalidFilterValue;

impl std::fmt::Display for InvalidFilterValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("A filter value is not present in the selected publication")
    }
}

impl std::error::Error for InvalidFilterValue {}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.status;
        (
            status,
            Json(ErrorResponse {
                error: ErrorBody {
                    code: self.code,
                    message: self.message,
                    request_id: self.request_id,
                },
            }),
        )
            .into_response()
    }
}

#[derive(Debug)]
pub(in crate::api) struct PublicationUnavailable;

impl std::fmt::Display for PublicationUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Gold publication is not available")
    }
}

impl std::error::Error for PublicationUnavailable {}

impl ApiError {
    pub(in crate::api) fn invalid_request(request_id: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "INVALID_REQUEST",
            message: "Os parâmetros da consulta são inválidos.",
            request_id: request_id.into(),
        }
    }

    pub(in crate::api) fn invalid_filter(request_id: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "INVALID_FILTER",
            message: "Um ou mais códigos de filtro não são válidos.",
            request_id: request_id.into(),
        }
    }

    pub(in crate::api) fn invalid_group(request_id: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "INVALID_GROUP_BY",
            message: "A dimensão solicitada não é permitida.",
            request_id: request_id.into(),
        }
    }

    pub(in crate::api) fn invalid_order(request_id: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "INVALID_ORDER",
            message: "A ordenação solicitada não é permitida.",
            request_id: request_id.into(),
        }
    }

    pub(in crate::api) fn not_found(request_id: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "PUBLICATION_NOT_FOUND",
            message: "Não há publicação Gold disponível para a referência solicitada.",
            request_id: request_id.into(),
        }
    }

    pub(in crate::api) fn unavailable(request_id: &str) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "DATA_SERVICE_UNAVAILABLE",
            message: "O serviço de dados está temporariamente indisponível.",
            request_id: request_id.into(),
        }
    }

    pub(in crate::api) fn rate_limited(request_id: &str) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "REQUEST_LIMIT_REACHED",
            message: "O serviço está atendendo o limite de consultas simultâneas.",
            request_id: request_id.into(),
        }
    }
}
