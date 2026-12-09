//! pqflow — Parquet -> SQL -> Parquet, dbt-style, on Apache DataFusion.

mod config;
mod gen;
mod runner;

use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "pqflow", version, about)]
struct Cli {
    /// Project directory containing pqflow.toml
    #[arg(short, long, default_value = ".")]
    project: PathBuf,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Generate sample Parquet data into ./data (pure SQL, no Python)
    GenData {
        #[arg(long, default_value_t = 100_000)]
        orders: i64,
        #[arg(long, default_value_t = 1_000)]
        customers: i64,
    },
    /// Run all models in order and write each to Parquet
    Run {
        /// Only run this model (its upstream outputs must already exist)
        #[arg(short, long)]
        select: Option<String>,
    },
    /// Run an ad-hoc SQL query against sources + built models and print the result
    Query { sql: String },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::GenData { orders, customers } => gen::generate(&cli.project, orders, customers).await,
        Cmd::Run { select } => {
            let cfg = config::Config::load(&cli.project)?;
            runner::run(&cli.project, &cfg, select.as_deref()).await
        }
        Cmd::Query { sql } => {
            let cfg = config::Config::load(&cli.project)?;
            runner::query(&cli.project, &cfg, &sql).await
        }
    }
}
