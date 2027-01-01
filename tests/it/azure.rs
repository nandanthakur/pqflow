//! Azure Blob Storage integration tests against Azurite. They need the emulator, so
//! they are ignored by default: `dev/run azure` starts it and runs them.

use crate::common::remote::{self, Remote};
use object_store::azure::MicrosoftAzureBuilder;
use pqflow::internals::location::Scheme;
use std::sync::Arc;

fn azure() -> Remote {
    Remote::new(Scheme::Azure, "PQFLOW_AZURE_TEST_CONTAINER", |container| {
        Arc::new(
            MicrosoftAzureBuilder::from_env()
                .with_container_name(container)
                .build()
                .unwrap(),
        )
    })
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn runs_a_pipeline_on_azure() {
    remote::runs_a_pipeline(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn failed_write_keeps_the_previous_azure_output() {
    remote::failed_model_keeps_its_output(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn checks_freshness_of_azure_sources() {
    remote::checks_freshness(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn reads_csv_columns_by_name_on_azure() {
    remote::reads_csv_columns_by_name(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn skips_unchanged_models_on_azure() {
    remote::skips_unchanged_models(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn rebuilds_after_a_source_object_changes_on_azure() {
    remote::rebuilds_after_a_source_object_changes(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn rebuilds_after_a_source_object_is_added_or_removed_on_azure() {
    remote::rebuilds_after_a_source_object_is_added_or_removed(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn locks_the_output_on_azure() {
    remote::locks_the_output(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn detects_overlapping_runs_on_azure() {
    remote::detects_overlapping_runs(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn replaces_a_directory_output_all_at_once_on_azure() {
    remote::replaces_a_directory_output_all_at_once(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn rolls_back_on_azure() {
    remote::rolls_back(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn renames_on_azure() {
    remote::renames(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn cleans_on_azure() {
    remote::cleans(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn skips_readers_on_azure() {
    remote::skips_readers(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn reads_arrow_sources_on_azure() {
    remote::reads_arrow_sources(&azure()).await;
}

#[tokio::test]
#[ignore = "needs Azurite: dev/run azure"]
async fn publishes_a_file_on_azure() {
    remote::publishes_a_file(&azure()).await;
}
