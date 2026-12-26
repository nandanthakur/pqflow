//! The connectors that every build of pqflow lists. One whose Cargo feature is off still loads,
//! and fails when it is used, naming the feature.

use crate::connectors::database::TYPES;
use crate::connectors::file_destination::File;
use crate::connectors::google_sheet::GoogleSheet;
use crate::connectors::postgres_destination::Postgres;
use crate::project::connector::Connectors;

pub fn built_in() -> Connectors {
    let databases = TYPES
        .into_iter()
        .fold(Connectors::default(), Connectors::with_source);
    databases
        .with_source(GoogleSheet)
        .with_destination(Postgres)
        .with_destination(File)
}
