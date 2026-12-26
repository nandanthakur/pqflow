//! The connectors that every build of pqflow lists. One whose Cargo feature is off still loads,
//! and fails when it is opened, naming the feature.

use crate::connectors::google_sheet::GoogleSheet;
use crate::database::TYPES;
use crate::project::connector::Connectors;

pub fn built_in() -> Connectors {
    let databases = TYPES
        .into_iter()
        .fold(Connectors::default(), Connectors::with_source);
    databases.with_source(GoogleSheet)
}
