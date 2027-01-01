//! The connection of a database that is a file: its path.

#[cfg(any(feature = "sqlite", feature = "duckdb"))]
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub(crate) struct File {
    written: String,
}

impl File {
    pub(crate) fn parse(connection: &str) -> Result<Self, String> {
        if connection.contains("://") {
            return Err("connection must be a local file path, not a URL".into());
        }
        Ok(Self {
            written: connection.to_string(),
        })
    }

    /// The path as the project has it.
    pub(crate) fn written(&self) -> &str {
        &self.written
    }

    #[cfg(any(feature = "sqlite", feature = "duckdb"))]
    pub(crate) fn path(&self, project: &Path) -> PathBuf {
        project.join(&self.written)
    }

    /// An error about the file without its path, which a connection hides like any other.
    #[cfg(any(feature = "sqlite", feature = "duckdb"))]
    pub(crate) fn clean(&self, project: &Path, error: &str) -> String {
        let path = self.path(project);
        let mut paths = vec![path.display().to_string(), self.written.clone()];
        // The database may print the path it resolved itself.
        paths.extend(std::fs::canonicalize(&path).map(|p| p.display().to_string()));
        paths.sort_by_key(|p| std::cmp::Reverse(p.len()));
        paths
            .iter()
            .fold(error.to_string(), |text, path| text.replace(path, "(file)"))
    }
}
