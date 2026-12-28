//! The integration tests, one module per feature. They are one program because
//! each test program links all of DataFusion, about 440 MB and several seconds.
//!
//! The tests share one process, so a test must not change the environment, the
//! working directory or anything else process-wide, and a store it registers with
//! `use_store` needs a bucket name no other module uses. A test that can't
//! do that is a file of its own in `tests/`: `cached_rows.rs` counts
//! allocations and `google_sheets.rs` sets environment variables.

#[path = "../common/mod.rs"]
mod common;

mod adbc_sources;
mod analyze;
mod azure;
mod azure_copies;
mod benchmarks;
mod cassandra_sources;
mod catalog;
mod changed_sql;
mod checks;
mod cluster;
mod cluster_rules;
mod compact;
mod compile;
mod compressed_sources;
mod config_env;
mod config_env_run;
mod connections;
mod connector_example;
mod connectors;
mod dag;
mod data_tests;
mod db_source_load;
mod decimal;
mod doc_links;
mod docs;
mod duckdb_sources;
mod empty_outputs;
mod events;
mod examples;
mod excel;
mod expand;
mod flight_sources;
mod formats;
mod freshness;
mod gcs;
mod guard;
mod header_keys;
mod http_api;
mod http_api_services;
mod http_server;
mod https;
mod incremental;
mod inspect;
mod large_copies;
mod layers;
mod library;
mod lineage;
mod location;
mod lock;
mod lookback;
mod lost_answers;
mod many_partitions;
mod memory_limit;
mod merge;
mod metrics;
mod mixed_sources;
mod model_settings;
mod mongodb_sources;
mod needed_outputs;
mod needed_sources;
mod observability;
mod odbc_sources;
mod parallel;
mod parallel_sources;
mod parquet_options;
mod partition;
mod partition_case;
mod partition_names;
mod partition_types;
mod portable_types;
mod publish;
mod publish_databases;
mod publish_file;
mod publish_http;
mod publish_sheet;
mod refresh;
mod remote_arrow;
mod remote_folders;
mod remote_outputs;
mod remote_requests;
mod remote_state;
mod results;
mod run;
mod run_queue;
mod run_tests;
mod s3;
mod safe_outputs;
mod schema_change;
mod server_sources;
mod severity;
mod sheet_config;
mod skip;
mod snapshots;
mod sort_by;
mod source_columns;
mod source_config;
mod sqlite_sources;
mod stopped_runs;
mod structure;
mod substrait;
mod test_select;
mod unit_tests;
mod upgrade;
mod vars;
mod views;
mod watch;
