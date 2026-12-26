//! The connectors that every build of pqflow lists. One whose Cargo feature is off still loads,
//! and fails when it is used, naming the feature.

use crate::connectors::database;
use crate::connectors::database_destination;
use crate::connectors::file_destination::File;
use crate::connectors::google_sheet::GoogleSheet;
use crate::connectors::http_destination::Http;
use crate::project::connector::Connectors;

pub fn built_in() -> Connectors {
    let sources = database::TYPES
        .into_iter()
        .fold(Connectors::default(), Connectors::with_source);
    database_destination::TYPES
        .into_iter()
        .fold(
            sources.with_source(GoogleSheet),
            Connectors::with_destination,
        )
        .with_destination(GoogleSheet)
        .with_destination(File)
        .with_destination(Http)
}
