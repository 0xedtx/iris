mod db;
mod handlers;
mod model;
mod publication;
mod query;
mod validation;

use std::{env, net::SocketAddr, sync::Arc};

use anyhow::{Context, Result};
use axum::{Router, routing::get};
use tokio::sync::Semaphore;
use tracing::info;

const DATASET: &str = "cnpj_active_establishments";
const MAX_LIMIT: i64 = 500;
const MAX_CONCURRENT_DATABASE_REQUESTS: usize = 8;

#[derive(Clone)]
pub(super) struct AppState {
    database_url: Arc<str>,
    database_slots: Arc<Semaphore>,
}

pub fn serve() -> Result<()> {
    let database_url = env::var("API_DATABASE_URL")
        .context("API_DATABASE_URL is required for the read-only API")?;
    let address: SocketAddr = env::var("API_BIND")
        .unwrap_or_else(|_| "0.0.0.0:3000".into())
        .parse()
        .context("API_BIND must be a socket address")?;
    let state = AppState {
        database_url: Arc::from(database_url),
        database_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_DATABASE_REQUESTS)),
    };
    let router = Router::new()
        .route("/healthz", get(handlers::health))
        .route("/docs", get(handlers::docs))
        .route("/openapi.yaml", get(handlers::openapi))
        .route(
            "/api/v1/publications/active",
            get(handlers::active_publication),
        )
        .route("/api/v1/filters", get(handlers::filters))
        .route(
            "/api/v1/establishments/distribution",
            get(handlers::distribution),
        )
        .route(
            "/api/v1/establishments/table",
            get(handlers::establishments_table),
        )
        .route("/api/v1/metadata", get(handlers::metadata))
        .with_state(state);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind(address).await?;
        info!(event = "api_listening", %address);
        axum::serve(listener, router).await?;
        Ok::<_, anyhow::Error>(())
    })
}
