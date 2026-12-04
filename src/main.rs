mod api;
mod cli;
mod comparison;
mod config;
mod domain;
mod error;
mod gold;
mod lake;
mod services;
mod silver;

use anyhow::Result;
use clap::Parser;
use tracing::error;
use tracing_subscriber::{EnvFilter, fmt};

fn main() -> Result<()> {
    initialize_logging();
    let cli = cli::Cli::parse();
    if let Err(error) = cli::run(cli) {
        error!(error = %error, "command_failed");
        return Err(error);
    }
    Ok(())
}

fn initialize_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    fmt()
        .json()
        .with_env_filter(filter)
        .with_target(true)
        .with_current_span(false)
        .init();
}
