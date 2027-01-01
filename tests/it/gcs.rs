//! Google Cloud Storage integration tests against fake-gcs-server. They need its
//! server, so they are ignored by default: `dev/run gcs` starts it and runs them.

use crate::common::remote::{self, Remote};
use object_store::gcp::GoogleCloudStorageBuilder;
use pqflow::internals::location::Scheme;
use std::sync::Arc;

fn gcs() -> Remote {
    Remote::new(Scheme::Gcs, "PQFLOW_GCS_TEST_BUCKET", |bucket| {
        Arc::new(
            GoogleCloudStorageBuilder::from_env()
                .with_bucket_name(bucket)
                .build()
                .unwrap(),
        )
    })
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn runs_a_pipeline_on_gcs() {
    remote::runs_a_pipeline(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn failed_write_keeps_the_previous_gcs_output() {
    remote::failed_model_keeps_its_output(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn checks_freshness_of_gcs_sources() {
    remote::checks_freshness(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn reads_csv_columns_by_name_on_gcs() {
    remote::reads_csv_columns_by_name(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn skips_unchanged_models_on_gcs() {
    remote::skips_unchanged_models(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn rebuilds_after_a_source_object_changes_on_gcs() {
    remote::rebuilds_after_a_source_object_changes(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn rebuilds_after_a_source_object_is_added_or_removed_on_gcs() {
    remote::rebuilds_after_a_source_object_is_added_or_removed(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn locks_the_output_on_gcs() {
    remote::locks_the_output(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn detects_overlapping_runs_on_gcs() {
    remote::detects_overlapping_runs(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn replaces_a_directory_output_all_at_once_on_gcs() {
    remote::replaces_a_directory_output_all_at_once(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn rolls_back_on_gcs() {
    remote::rolls_back(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn renames_on_gcs() {
    remote::renames(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn cleans_on_gcs() {
    remote::cleans(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn skips_readers_on_gcs() {
    remote::skips_readers(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn reads_arrow_sources_on_gcs() {
    remote::reads_arrow_sources(&gcs()).await;
}

#[tokio::test]
#[ignore = "needs fake-gcs-server: dev/run gcs"]
async fn publishes_a_file_on_gcs() {
    remote::publishes_a_file(&gcs()).await;
}
