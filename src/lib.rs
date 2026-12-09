//! pqflow — Parquet -> SQL -> Parquet, dbt-style, on Apache DataFusion.

pub mod checks;
pub mod config;
pub mod dag;
pub mod gen;
pub mod runner;
