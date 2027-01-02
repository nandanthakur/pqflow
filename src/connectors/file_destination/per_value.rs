//! A file for each value of a column: `path = "exports/{country}.csv"`.
//!
//! All files are staged first, so rows that fail part way change nothing. Then they take their
//! places one by one: there is no way to replace several files in one step.
//!
//! The names of the files are kept in a list next to them. Without it, the file of a value that
//! the output no longer has would stay, with rows that were deleted. The list has a file's name
//! before the file is there, so a run that is killed forgets none.

use crate::connectors::encoded_file::Encoding;
use crate::storage::location::Location;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::prelude::{cast, ident, lit, DataFrame, Expr, SessionContext};
use object_store::ObjectStoreExt;
use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;

/// More is a mistake, such as the column of a key. Each file reads the whole output.
const MOST_FILES: usize = 10_000;

/// What a name can't have in a bucket, on Windows, or in a path that DataFusion reads.
const REFUSED: &[char] = &[
    '/', '\\', '*', '?', '[', ']', '#', '%', '{', '}', '"', '<', '>', '|', ':', '^', '`', '~',
];

/// The name of a file with a column in it.
pub(super) struct Pattern {
    before: String,
    column: String,
    after: String,
}

/// A file to write: its name, the value, and how many rows have it.
struct Part {
    name: String,
    value: String,
    rows: u64,
}

impl Pattern {
    /// `None` when `path`, whose last part is `name`, has no column.
    pub(super) fn read(path: &str, name: &str) -> Result<Option<Self>> {
        if !path.contains(['{', '}']) {
            return Ok(None);
        }
        let parts = name.split_once('{').and_then(|(before, rest)| {
            let (column, after) = rest.split_once('}')?;
            Some([before, column, after])
        });
        let braces = path.matches(['{', '}']).count();
        match parts {
            Some([before, column, after]) if braces == 2 && !column.is_empty() => Ok(Some(Self {
                before: before.to_string(),
                column: column.to_string(),
                after: after.to_string(),
            })),
            _ => bail!(
                "path \"{path}\" can have braces only around one column, in the name of the \
                 file, such as \"exports/{{country}}.csv\""
            ),
        }
    }

    /// The name of something that belongs to all the files.
    pub(super) fn hidden(&self, suffix: &str) -> String {
        format!(".{}{}{}.{suffix}", self.before, self.column, self.after)
    }

    /// Writes `df` to the files in `folder`, by way of the folder `staged`. The caller removes
    /// that one after an error.
    pub(super) async fn write(
        &self,
        df: DataFrame,
        ctx: &SessionContext,
        encoding: &Encoding,
        folder: &Location,
        staged: &Location,
    ) -> Result<u64> {
        let parts = self.parts(&df).await?;
        staged.remove(ctx).await?;
        for place in [folder, staged]
            .into_iter()
            .filter_map(Location::local_path)
        {
            std::fs::create_dir_all(place)
                .with_context(|| format!("creating {}", place.display()))?;
        }
        let mut written = 0;
        for part in &parts {
            self.check_place(&folder.join(&part.name), &staged.join(&part.name))?;
            let rows = df.clone().filter(self.value().eq(lit(&part.value)))?;
            let rows = encoding.write(rows, &staged.join(&part.name).url()).await?;
            if rows != part.rows {
                bail!(
                    "{} has {rows} rows, and not the {} that were counted before: the model gives \
                     other rows each time it is read; build it as a table and not as a view",
                    part.name,
                    part.rows
                );
            }
            written += rows;
        }
        self.put(&parts, ctx, folder, staged).await?;
        staged.remove(ctx).await?;
        Ok(written)
    }

    fn value(&self) -> Expr {
        cast(ident(&self.column), DataType::Utf8)
    }

    /// The files that `df` needs.
    async fn parts(&self, df: &DataFrame) -> Result<Vec<Part>> {
        let column = &self.column;
        let fields = df.schema().fields();
        let Some(field) = fields.iter().find(|f| f.name() == column) else {
            bail!("the path names the column '{column}', which the model doesn't have");
        };
        if field.data_type().is_nested() {
            bail!(
                "the path names the column '{column}', whose type {} can't be in a name",
                field.data_type()
            );
        }
        let values = df
            .clone()
            .aggregate(
                vec![self.value().alias("value")],
                vec![count(lit(1)).alias("rows")],
            )?
            .limit(0, Some(MOST_FILES + 1))?
            .collect()
            .await?;
        let mut parts = BTreeMap::new();
        for batch in &values {
            let rows = batch.column(1).as_primitive::<Int64Type>();
            for (value, rows) in batch.column(0).as_string::<i32>().iter().zip(rows.values()) {
                let part = self.part(value, u64::try_from(*rows)?)?;
                // A disk of a Mac or of Windows takes the two for one file.
                if let Some(other) = parts.insert(part.name.to_lowercase(), part) {
                    bail!(
                        "two values of the column '{column}' differ only in upper and lower case, \
                         and would share a file: one is {:?}",
                        other.value
                    );
                }
            }
        }
        if parts.len() > MOST_FILES {
            bail!("the column '{column}' has more than {MOST_FILES} values, and each is a file");
        }
        Ok(parts.into_values().collect())
    }

    fn part(&self, value: Option<&str>, rows: u64) -> Result<Part> {
        let column = &self.column;
        let Some(value) = value.filter(|v| !v.trim().is_empty()) else {
            bail!(
                "{rows} rows have no value in the column '{column}', which names their file; give \
                 them one in the SQL, such as COALESCE({column}, 'none')"
            );
        };
        let name = format!("{}{value}{}", self.before, self.after);
        let is_refused = |c: char| c.is_control() || REFUSED.contains(&c);
        if value.contains(is_refused) || name.starts_with('.') {
            bail!(
                "the value {value:?} of the column '{column}' can't be in the name of a file; \
                 replace it in the SQL"
            );
        }
        Ok(Part {
            name,
            value: value.to_string(),
            rows,
        })
    }

    /// Moving a file onto a folder would replace the folder, and some disks have one file for two
    /// ways to write a letter.
    fn check_place(&self, file: &Location, staged: &Location) -> Result<()> {
        if file.local_path().is_some_and(|path| path.is_dir()) {
            bail!("{file} is a folder; nothing was changed");
        }
        if staged.local_path().is_some_and(|path| path.exists()) {
            bail!(
                "two values of the column '{}' are the same name on this disk: {file}",
                self.column
            );
        }
        Ok(())
    }

    /// Moves the staged files to their places, and deletes those of values that are gone.
    async fn put(
        &self,
        parts: &[Part],
        ctx: &SessionContext,
        folder: &Location,
        staged: &Location,
    ) -> Result<()> {
        let list = folder.join(&self.hidden("files"));
        let old = read_list(ctx, &list).await?;
        let new: BTreeSet<String> = parts.iter().map(|part| part.name.clone()).collect();
        let both: BTreeSet<String> = old.union(&new).cloned().collect();
        if both != old {
            self.save_list(ctx, folder, &both).await?;
        }
        for name in &new {
            let file = folder.join(name);
            staged.join(name).rename_to(ctx, &file).await?;
        }
        for name in old.difference(&new) {
            let file = folder.join(name);
            if file.is_file(ctx).await? {
                file.remove(ctx).await?;
            }
        }
        if both != new {
            self.save_list(ctx, folder, &new).await?;
        }
        Ok(())
    }

    /// In one step, so that a run that is killed leaves the old list or the new one.
    async fn save_list(
        &self,
        ctx: &SessionContext,
        folder: &Location,
        names: &BTreeSet<String>,
    ) -> Result<()> {
        let list = folder.join(&self.hidden("files"));
        let writing = || format!("writing {list}");
        let text: String = names.iter().map(|name| format!("{name}\n")).collect();
        let staged = folder.join(&self.hidden("files.staging"));
        let (Some(to), Some(staged)) = (list.local_path(), staged.local_path()) else {
            let (store, key) = list.store(ctx)?;
            store.put(&key, text.into()).await.with_context(writing)?;
            return Ok(());
        };
        std::fs::write(staged, text).with_context(writing)?;
        std::fs::rename(staged, to).with_context(writing)
    }
}

/// The names in the list. A name with a `/`, which pqflow never writes, would be a file elsewhere.
async fn read_list(ctx: &SessionContext, list: &Location) -> Result<BTreeSet<String>> {
    let reading = || format!("reading {list}");
    let text = if let Some(path) = list.local_path() {
        match std::fs::read_to_string(path) {
            Err(e) if e.kind() == ErrorKind::NotFound => String::new(),
            read => read.with_context(reading)?,
        }
    } else {
        let (store, key) = list.store(ctx)?;
        match store.get(&key).await {
            Err(object_store::Error::NotFound { .. }) => String::new(),
            got => {
                let bytes = got.with_context(reading)?.bytes().await;
                String::from_utf8(bytes.with_context(reading)?.to_vec()).with_context(reading)?
            }
        }
    };
    let names = text.lines().filter(|name| !name.is_empty());
    if let Some(name) = names
        .clone()
        .find(|n| n.contains(REFUSED) || n.starts_with('.'))
    {
        bail!(
            "{list} has the name {name:?}, which isn't one of pqflow's; correct or delete the list"
        );
    }
    Ok(names.map(str::to_string).collect())
}
