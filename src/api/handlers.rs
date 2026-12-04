use super::{
    AppState, DATASET,
    db::database,
    model::{
        ActivePublicationResponse, ApiError, DistributionQuery, DistributionResponse, FiltersQuery,
        FiltersResponse, Metadata, MetadataResponse, Page, PublicationQuery, PublicationSummary,
        TableQuery, TableResponse,
    },
    publication::{
        active_publication_record, dimension_metadata, load_coverage, make_meta,
        selected_publication,
    },
    query::{
        GroupDimension, TableOrder, load_distribution, load_filters, load_table,
        validate_filter_values,
    },
    validation::{pagination, request_id, validate_filters, validate_publication},
};
use axum::{
    Json,
    extract::{Query, State, rejection::QueryRejection},
    http::header,
    response::{Html, IntoResponse},
};

pub(super) async fn docs() -> Html<&'static str> {
    Html(include_str!("docs.html"))
}

pub(super) async fn openapi() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/yaml; charset=utf-8")],
        include_str!("../../openapi.yaml"),
    )
}

pub(super) async fn health(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let request_id = request_id();
    database(&state, &request_id, |client| {
        client.query_one("SELECT 1", &[])?;
        Ok(())
    })
    .await?;
    Ok(Json(serde_json::json!({ "status": "ok" })))
}

pub(super) async fn active_publication(
    State(state): State<AppState>,
) -> Result<Json<ActivePublicationResponse>, ApiError> {
    let request_id = request_id();
    let publication = database(&state, &request_id, |client| {
        let publication = active_publication_record(client)?;
        let coverage = load_coverage(client, &publication.gold_run_id)?;
        Ok(PublicationSummary {
            publication: publication.publication,
            dataset: DATASET,
            status: "published",
            gold_run_id: publication.gold_run_id,
            source: publication.source,
            universe: publication.universe,
            published_at: publication.published_at,
            schema_version: publication.schema_version,
            row_count: publication.row_count,
            coverage,
        })
    })
    .await?;
    Ok(Json(ActivePublicationResponse { data: publication }))
}

pub(super) async fn filters(
    State(state): State<AppState>,
    query: Result<Query<FiltersQuery>, QueryRejection>,
) -> Result<Json<FiltersResponse>, ApiError> {
    let request_id = request_id();
    let Query(query) = query.map_err(|_| ApiError::invalid_request(&request_id))?;
    validate_publication(query.publication.as_deref(), &request_id)?;
    validate_filters(&query.filters, &request_id)?;
    let filters = database(&state, &request_id, move |client| {
        let publication = selected_publication(client, query.publication.as_deref())?;
        validate_filter_values(client, &publication.gold_run_id, &query.filters)?;
        let coverage = load_coverage(client, &publication.gold_run_id)?;
        let data = load_filters(client, &publication.gold_run_id, &query.filters)?;
        Ok(FiltersResponse {
            data,
            meta: make_meta(publication, coverage, query.filters),
        })
    })
    .await?;
    Ok(Json(filters))
}

pub(super) async fn distribution(
    State(state): State<AppState>,
    query: Result<Query<DistributionQuery>, QueryRejection>,
) -> Result<Json<DistributionResponse>, ApiError> {
    let request_id = request_id();
    let Query(query) = query.map_err(|_| ApiError::invalid_request(&request_id))?;
    validate_publication(query.publication.as_deref(), &request_id)?;
    validate_filters(&query.filters, &request_id)?;
    let group = GroupDimension::parse(&query.group_by)
        .ok_or_else(|| ApiError::invalid_group(&request_id))?;
    let (limit, offset) = pagination(query.limit, query.offset, &request_id)?;
    let response = database(&state, &request_id, move |client| {
        let publication = selected_publication(client, query.publication.as_deref())?;
        validate_filter_values(client, &publication.gold_run_id, &query.filters)?;
        let coverage = load_coverage(client, &publication.gold_run_id)?;
        let (mut rows, has_more) = load_distribution(
            client,
            &publication.gold_run_id,
            group,
            &query.filters,
            limit,
            offset,
        )?;
        rows.truncate(limit as usize);
        let next_offset = has_more.then_some(offset + limit);
        Ok(DistributionResponse {
            data: rows,
            meta: make_meta(publication, coverage, query.filters),
            page: Page {
                limit,
                offset,
                next_offset,
            },
        })
    })
    .await?;
    Ok(Json(response))
}

pub(super) async fn establishments_table(
    State(state): State<AppState>,
    query: Result<Query<TableQuery>, QueryRejection>,
) -> Result<Json<TableResponse>, ApiError> {
    let request_id = request_id();
    let Query(query) = query.map_err(|_| ApiError::invalid_request(&request_id))?;
    validate_publication(query.publication.as_deref(), &request_id)?;
    validate_filters(&query.filters, &request_id)?;
    let (limit, offset) = pagination(query.limit, query.offset, &request_id)?;
    let order = TableOrder::parse(query.order_by.as_deref(), query.order.as_deref())
        .ok_or_else(|| ApiError::invalid_order(&request_id))?;
    let response = database(&state, &request_id, move |client| {
        let publication = selected_publication(client, query.publication.as_deref())?;
        validate_filter_values(client, &publication.gold_run_id, &query.filters)?;
        let coverage = load_coverage(client, &publication.gold_run_id)?;
        let (mut rows, has_more) = load_table(
            client,
            &publication.gold_run_id,
            &query.filters,
            order,
            limit,
            offset,
        )?;
        rows.truncate(limit as usize);
        let next_offset = has_more.then_some(offset + limit);
        Ok(TableResponse {
            data: rows,
            meta: make_meta(publication, coverage, query.filters),
            page: Page {
                limit,
                offset,
                next_offset,
            },
        })
    })
    .await?;
    Ok(Json(response))
}

pub(super) async fn metadata(
    State(state): State<AppState>,
    query: Result<Query<PublicationQuery>, QueryRejection>,
) -> Result<Json<MetadataResponse>, ApiError> {
    let request_id = request_id();
    let Query(query) = query.map_err(|_| ApiError::invalid_request(&request_id))?;
    validate_publication(query.publication.as_deref(), &request_id)?;
    let response = database(&state, &request_id, move |client| {
        let publication = selected_publication(client, query.publication.as_deref())?;
        let coverage = load_coverage(client, &publication.gold_run_id)?;
        Ok(MetadataResponse {
            data: Metadata {
                api_version: "v1",
                dataset: DATASET,
                measure: "active_establishments",
                source: publication.source.clone(),
                universe: publication.universe.clone(),
                publication: publication.publication.clone(),
                published_at: publication.published_at.clone(),
                gold_run_id: publication.gold_run_id.clone(),
                schema_version: publication.schema_version.clone(),
                row_count: publication.row_count,
                dimensions: dimension_metadata(&coverage),
                coverage,
            },
        })
    })
    .await?;
    Ok(Json(response))
}

#[cfg(test)]
mod docs_tests {
    use axum::{body::to_bytes, http::header, response::IntoResponse};

    use super::{docs, openapi};

    #[tokio::test]
    async fn swagger_page_loads_the_local_openapi_document() {
        let page = docs().await.0;

        assert!(page.contains("url: \"/openapi.yaml\""));
    }

    #[tokio::test]
    async fn openapi_handler_returns_yaml_with_the_expected_content_type() {
        let response = openapi().await.into_response();

        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/yaml; charset=utf-8"
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let document = std::str::from_utf8(&body).unwrap();
        assert!(document.starts_with("openapi: 3.1.0"));
    }
}
