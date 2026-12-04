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

fn main() -> Result<()> {
    let cli = cli::Cli::parse();
    cli::run(cli)
}
