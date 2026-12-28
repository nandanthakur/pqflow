//! Where the text of a project comes from: `pqflow.toml`, `models/` and `data_tests/` of a
//! folder, or what a program gave the loader instead. Either way the project has a folder,
//! which relative paths start from.
//!
//! A folder is read when each part is needed: a broken file in `data_tests/` stops only the
//! commands that test.

use crate::util::files::{linked_sql_folders, shown_in, sql_files};
use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

const CONFIG: &str = "pqflow.toml";
pub(crate) const MODELS: &str = "models";
/// The folder of the SQL tests.
pub const DATA_TESTS: &str = "data_tests";

/// The text of a model or a SQL test.
#[derive(Debug, Clone)]
pub struct SqlFile {
    pub sql: String,
    /// The file relative to the project, with `/`; `None` when the text was given.
    pub path: Option<String>,
}

#[derive(Clone)]
pub struct ProjectFiles {
    root: PathBuf,
    /// Set when the text was given: then the folder is not read.
    given: Option<Given>,
}

#[derive(Clone, Default)]
struct Given {
    config: Option<String>,
    /// Names and SQL, as they were given.
    models: Vec<(String, String)>,
    data_tests: Vec<(String, String)>,
}

impl ProjectFiles {
    /// The files of the folder `root`.
    pub fn of(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            given: None,
        }
    }

    pub(crate) fn with_config(self, toml: String) -> Self {
        self.with(|given| given.config = Some(toml))
    }

    pub(crate) fn with_model(self, name: String, sql: String) -> Self {
        self.with(|given| given.models.push((name, sql)))
    }

    pub(crate) fn with_data_test(self, name: String, sql: String) -> Self {
        self.with(|given| given.data_tests.push((name, sql)))
    }

    fn with(mut self, add: impl FnOnce(&mut Given)) -> Self {
        add(self.given.get_or_insert_default());
        self
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Whether the text was given, so there are no files that could change.
    pub(crate) fn is_given(&self) -> bool {
        self.given.is_some()
    }

    /// The text of the config, and what to call it in an error.
    pub(crate) fn config(&self) -> Result<(String, String)> {
        let Some(given) = &self.given else {
            let path = self.root.join(CONFIG);
            let shown = path.display().to_string();
            let text = std::fs::read_to_string(&path);
            return Ok((text.with_context(|| format!("reading {shown}"))?, shown));
        };
        let text = given.config.clone().context(
            "the project has models or tests given as text, but no config: \
             give the text of its pqflow.toml too",
        )?;
        Ok((text, "the given config".to_string()))
    }

    /// The SQL of each model, by name.
    pub(crate) fn models(&self) -> Result<BTreeMap<String, SqlFile>> {
        match &self.given {
            Some(given) => by_name("model", &given.models),
            None => self.read_sql(MODELS, "model"),
        }
    }

    /// The SQL of each data test, by name; none without the folder.
    pub(crate) fn data_tests(&self) -> Result<BTreeMap<String, SqlFile>> {
        match &self.given {
            Some(given) => by_name("data test", &given.data_tests),
            None if !self.root.join(DATA_TESTS).exists() => Ok(BTreeMap::new()),
            None => self.read_sql(DATA_TESTS, "data test"),
        }
    }

    /// The links in `models/` and `data_tests/` to folders whose `.sql` files are not read.
    pub(crate) fn unread_links(&self) -> Vec<String> {
        if self.is_given() {
            return Vec::new();
        }
        [MODELS, DATA_TESTS]
            .into_iter()
            .flat_map(|folder| linked_sql_folders(&self.root, folder))
            .map(|link| shown_in(&self.root, &link))
            .collect()
    }

    /// The files at any depth in `folder`, by the name of the file alone.
    fn read_sql(&self, folder: &str, what: &str) -> Result<BTreeMap<String, SqlFile>> {
        let mut files = BTreeMap::<String, SqlFile>::new();
        for path in sql_files(&self.root, folder)? {
            let name = path
                .file_stem()
                .and_then(|s| s.to_str())
                .with_context(|| format!("{what} file name {} is not UTF-8", path.display()))?;
            let text = std::fs::read_to_string(&path)
                .with_context(|| format!("reading {}", path.display()))?;
            let shown = shown_in(&self.root, &path);
            let file = SqlFile {
                sql: text,
                path: Some(shown.clone()),
            };
            if let Some(other) = files.insert(name.to_string(), file) {
                let other = other.path.unwrap_or_default();
                bail!("{other} and {shown} both have the name '{name}'; rename one of them");
            }
        }
        Ok(files)
    }
}

/// `given` by name. A name must be one that a file can have, and no two can be the same.
fn by_name(what: &str, given: &[(String, String)]) -> Result<BTreeMap<String, SqlFile>> {
    let mut files = BTreeMap::new();
    for (name, text) in given {
        if name.is_empty() || name.contains(['/', '\\', '\0']) {
            bail!("a {what} can't be named '{name}': its output needs a file name");
        }
        let file = SqlFile {
            sql: text.clone(),
            path: None,
        };
        if files.insert(name.clone(), file).is_some() {
            bail!("{what} '{name}' was given twice");
        }
    }
    Ok(files)
}

// A config can hold a password.
impl fmt::Debug for ProjectFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut files = f.debug_struct("ProjectFiles");
        files.field("root", &self.root).finish_non_exhaustive()
    }
}
