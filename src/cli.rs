use std::path::PathBuf;

use anyhow::{Result, bail};
use clap::{Args, Parser, Subcommand};
use tracing::info;

use crate::{
    config::{DEFAULT_PUBLICATION, Settings, ensure_lake_root},
    domain::ResourceName,
    lake::LakeLayout,
};

#[derive(Debug, Parser)]
#[command(
    name = "iris",
    about = "Pipeline de dados e API de consulta do Observatório Íris"
)]
pub struct Cli {
    #[command(subcommand)]
    command: RootCommand,
}

#[derive(Debug, Subcommand)]
enum RootCommand {
    Cnpj(CnpjArgs),
    Caged(CagedArgs),
    Api(ApiArgs),
    Silver(SilverArgs),
    Gold(GoldArgs),
    Compare(CompareArgs),
}

#[derive(Debug, Args)]
struct ApiArgs {
    #[command(subcommand)]
    command: ApiCommand,
}

#[derive(Debug, Subcommand)]
enum ApiCommand {
    Serve,
}

#[derive(Debug, Args)]
struct CagedArgs {
    #[command(subcommand)]
    command: CagedCommand,
}

#[derive(Debug, Subcommand)]
enum CagedCommand {
    Ingest(CagedIngestOptions),
}

#[derive(Debug, Args)]
struct CagedIngestOptions {
    #[arg(long)]
    competencia: String,
    #[arg(long)]
    arquivo: PathBuf,
    #[arg(long)]
    source_url: String,
    #[arg(long, value_enum)]
    tipo: crate::services::caged::ArtifactKind,
    #[arg(long)]
    layout_version: Option<String>,
    #[arg(long)]
    lake: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct CompareArgs {
    #[command(subcommand)]
    command: CompareCommand,
}
#[derive(Debug, Subcommand)]
enum CompareCommand {
    Cnpj(CompareCnpjArgs),
}
#[derive(Debug, Args)]
struct CompareCnpjArgs {
    #[command(subcommand)]
    command: CompareCnpjCommand,
}
#[derive(Debug, Subcommand)]
enum CompareCnpjCommand {
    Establishments(CompareOptions),
}
#[derive(Debug, Args)]
struct CompareOptions {
    #[arg(long)]
    base: String,
    #[arg(long)]
    comparison: String,
    #[arg(long)]
    lake: Option<PathBuf>,
    #[arg(long)]
    dry_run: bool,
}

#[derive(Debug, Args)]
struct GoldArgs {
    #[command(subcommand)]
    command: GoldCommand,
}
#[derive(Debug, Subcommand)]
enum GoldCommand {
    Cnpj(GoldCnpjArgs),
}
#[derive(Debug, Args)]
struct GoldCnpjArgs {
    #[command(subcommand)]
    command: GoldCnpjCommand,
}
#[derive(Debug, Subcommand)]
enum GoldCnpjCommand {
    ActiveEstablishments(GoldOptions),
}
#[derive(Debug, Args)]
struct GoldOptions {
    #[arg(long, default_value = DEFAULT_PUBLICATION)]
    publication: String,
    #[arg(long)]
    silver_run: String,
    #[arg(long)]
    lake: Option<PathBuf>,
    #[arg(long, conflicts_with = "publish_postgres")]
    dry_run: bool,
    #[arg(long)]
    publish_postgres: bool,
}

#[derive(Debug, Args)]
struct SilverArgs {
    #[command(subcommand)]
    command: SilverCommand,
}

#[derive(Debug, Subcommand)]
enum SilverCommand {
    Cnpj(SilverCnpjArgs),
}

#[derive(Debug, Args)]
struct SilverCnpjArgs {
    #[command(subcommand)]
    command: SilverCnpjCommand,
}

#[derive(Debug, Subcommand)]
enum SilverCnpjCommand {
    Establishments(TransformOptions),
}

#[derive(Debug, Args)]
struct TransformOptions {
    #[arg(long, default_value = DEFAULT_PUBLICATION)]
    publication: String,
    #[arg(long)]
    lake: Option<PathBuf>,
    #[arg(long, default_value = "0.1.0")]
    transform_version: String,
}

#[derive(Debug, Args)]
struct CnpjArgs {
    #[command(subcommand)]
    command: CnpjCommand,
}

#[derive(Debug, Subcommand)]
enum CnpjCommand {
    Discover(Options),
    Download(DownloadOptions),
    Verify(Options),
    Report(Options),
    Bronze(BronzeArgs),
}

#[derive(Debug, Args)]
struct BronzeArgs {
    #[command(subcommand)]
    command: BronzeCommand,
}
#[derive(Debug, Subcommand)]
enum BronzeCommand {
    Promote(Options),
}

#[derive(Debug, Args)]
struct Options {
    #[arg(long, default_value = DEFAULT_PUBLICATION)]
    publication: String,
    #[arg(long)]
    lake: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct DownloadOptions {
    #[command(flatten)]
    options: Options,
    #[arg(long, conflicts_with = "all")]
    only: Option<String>,
    #[arg(long)]
    all: bool,
}

pub fn run(cli: Cli) -> Result<()> {
    match cli.command {
        RootCommand::Caged(args) => match args.command {
            CagedCommand::Ingest(options) => {
                let lake = options
                    .lake
                    .or_else(|| std::env::var_os("LAKE_ROOT").map(PathBuf::from))
                    .unwrap_or_else(|| PathBuf::from("./lake"));
                ensure_lake_root(&lake)?;
                crate::services::caged::ingest(
                    &lake,
                    &options.competencia,
                    &options.arquivo,
                    &options.source_url,
                    options.tipo,
                    options.layout_version.as_deref(),
                )
            }
        },
        RootCommand::Api(args) => match args.command {
            ApiCommand::Serve => crate::api::serve(),
        },
        RootCommand::Cnpj(args) => match args.command {
            CnpjCommand::Discover(options) => {
                let (settings, layout) = prepare(options)?;
                crate::services::discovery::discover(&layout, &settings.publication.to_string())?;
                Ok(())
            }
            CnpjCommand::Download(options) => {
                if let Some(name) = &options.only {
                    ResourceName::parse(name)?;
                }
                let (settings, layout) = prepare(options.options)?;
                crate::services::acquisition::download(
                    &layout,
                    &settings.lake,
                    &settings.publication.to_string(),
                    options.only.as_deref(),
                    options.all,
                )?;
                Ok(())
            }
            CnpjCommand::Verify(options) => {
                let (settings, layout) = prepare(options)?;
                let count = crate::services::bronze::verify_all(
                    &layout,
                    &settings.lake,
                    &settings.publication.to_string(),
                )?;
                info!(
                    event = "cnpj_bronze_verification_summary",
                    resources = count
                );
                Ok(())
            }
            CnpjCommand::Report(options) => run_placeholder("report", options),
            CnpjCommand::Bronze(args) => match args.command {
                BronzeCommand::Promote(options) => {
                    let settings = Settings::new(&options.publication, options.lake)?;
                    ensure_lake_root(&settings.lake)?;
                    let publication = settings.publication.to_string();
                    let layout = LakeLayout::new(&settings.lake, settings.publication);
                    let count =
                        crate::services::bronze::promote(&layout, &settings.lake, &publication)?;
                    info!(
                        event = "cnpj_bronze_promotion_summary",
                        publication,
                        resources = count
                    );
                    Ok(())
                }
            },
        },
        RootCommand::Silver(args) => match args.command {
            SilverCommand::Cnpj(args) => match args.command {
                SilverCnpjCommand::Establishments(options) => {
                    let settings = Settings::new(&options.publication, options.lake)?;
                    ensure_lake_root(&settings.lake)?;
                    crate::silver::cnpj::run(
                        &settings.publication.to_string(),
                        &settings.lake,
                        &options.transform_version,
                    )
                }
            },
        },
        RootCommand::Gold(args) => match args.command {
            GoldCommand::Cnpj(args) => match args.command {
                GoldCnpjCommand::ActiveEstablishments(options) => {
                    let settings = Settings::new(&options.publication, options.lake)?;
                    ensure_lake_root(&settings.lake)?;
                    crate::gold::cnpj::run(
                        &settings.lake,
                        &settings.publication.to_string(),
                        &options.silver_run,
                        options.dry_run,
                        options.publish_postgres,
                    )
                }
            },
        },
        RootCommand::Compare(args) => match args.command {
            CompareCommand::Cnpj(args) => match args.command {
                CompareCnpjCommand::Establishments(options) => {
                    crate::config::Publication::parse(&options.base)?;
                    crate::config::Publication::parse(&options.comparison)?;
                    let settings = Settings::new(&options.base, options.lake)?;
                    ensure_lake_root(&settings.lake)?;
                    crate::comparison::cnpj::run(
                        &settings.lake,
                        &options.base,
                        &options.comparison,
                        options.dry_run,
                    )
                }
            },
        },
    }
}

fn run_placeholder(action: &str, options: Options) -> Result<()> {
    let (_settings, layout) = prepare(options)?;
    bail!(
        "{action} ainda não implementado; lake preparado em {}",
        layout.catalog_path().display(),
    )
}

fn prepare(options: Options) -> Result<(Settings, LakeLayout)> {
    let settings = Settings::new(&options.publication, options.lake)?;
    ensure_lake_root(&settings.lake)?;
    let layout = LakeLayout::new(&settings.lake, settings.publication.clone());
    layout.initialize()?;
    Ok((settings, layout))
}
