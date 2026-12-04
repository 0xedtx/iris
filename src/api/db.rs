use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use postgres::{Client, NoTls};
use tracing::error;

use super::{
    AppState,
    model::{ApiError, InvalidFilterValue, PublicationUnavailable},
};

pub(super) async fn database<T, F>(
    state: &AppState,
    request_id: &str,
    operation: F,
) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: FnOnce(&mut Client) -> Result<T> + Send + 'static,
{
    let permit = state
        .database_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::rate_limited(request_id))?;
    let database_url = Arc::clone(&state.database_url);
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut config: postgres::Config =
            database_url.parse().context("parsing API_DATABASE_URL")?;
        config.connect_timeout(Duration::from_secs(5));
        let mut client = config
            .connect(NoTls)
            .context("connecting to the read-only database")?;
        client.batch_execute(
            "SET default_transaction_read_only = on; SET statement_timeout = '5s'",
        )?;
        operation(&mut client)
    })
    .await
    .map_err(|_| ApiError::unavailable(request_id))?;
    result.map_err(|error| {
        if error.downcast_ref::<PublicationUnavailable>().is_some() {
            return ApiError::not_found(request_id);
        }
        if error.downcast_ref::<InvalidFilterValue>().is_some() {
            return ApiError::invalid_filter(request_id);
        }
        error!(request_id, error = %error, "api_database_error");
        ApiError::unavailable(request_id)
    })
}
