//! The connectors that every build of pqflow lists. One whose Cargo feature is off still loads,
//! and fails when it is used, naming the feature.

use crate::connectors::databases::with_databases;
use crate::connectors::file_destination::File;
use crate::connectors::google_sheet::GoogleSheet;
use crate::connectors::http_api::HttpApi;
use crate::connectors::http_destination::Http;
use crate::project::connector::Connectors;

pub fn built_in() -> Connectors {
    with_databases(Connectors::default())
        .with_source(GoogleSheet)
        .with_source(HttpApi)
        .with_destination(GoogleSheet)
        .with_destination(File)
        .with_destination(Http)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_database_has_a_feature_and_shares_no_scheme() {
        let manifest: toml::Table = include_str!("../../Cargo.toml").parse().unwrap();
        let connectors = built_in();
        let databases: Vec<_> = connectors
            .sources()
            .filter(|kind| kind.variables().contains(&"connection"))
            .collect();
        assert_eq!(databases.len(), 12);
        for (i, kind) in databases.iter().enumerate() {
            let name = kind.name();
            assert!(manifest["features"].get(name).is_some(), "{name}");
            for other in &databases[..i] {
                assert!(
                    !kind.schemes().iter().any(|s| other.schemes().contains(s)),
                    "{name} and {}",
                    other.name()
                );
            }
        }
        connectors.check().unwrap();
    }
}
