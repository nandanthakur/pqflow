//! Tells a folder that is a Delta or Iceberg table from a folder of files.
//!
//! Such a table changes and deletes rows by writing new files. The old ones stay for a while,
//! and only a log inside says which files count. Read as a folder, the table has the rows that
//! were changed or deleted too, and nothing would say so. So it is refused, unless the source
//! sets `all_files`.
//!
//! Tests: `tests/it/table_folders.rs`.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableFormat {
    Delta,
    Iceberg,
}

/// The folder of a table that has files for which `is_read` holds, and what is wrong with that.
/// All paths go from the source's folder down; `listed` has every file there.
pub(crate) fn table_with(
    listed: &[String],
    is_read: impl Fn(&str) -> bool,
) -> Option<(&str, &'static str)> {
    // First the tables, as nearly every folder has none.
    let mut tables: Vec<_> = listed.iter().filter_map(|file| table_of(file)).collect();
    tables.sort_by_key(|(_, folder)| *folder);
    tables.dedup();
    let (format, folder) = tables.into_iter().find(|(_, folder)| {
        let mut read = listed.iter().filter(|file| is_read(file));
        read.any(|file| is_below(file, folder))
    })?;
    Some((folder, format.advice()))
}

/// The table that `file` is the log of, and the table's folder: "" for the source's own.
fn table_of(file: &str) -> Option<(TableFormat, &str)> {
    let (folder, name) = file.rsplit_once('/')?;
    let (above, log) = folder.rsplit_once('/').unwrap_or(("", folder));
    let is_list = name.ends_with(".metadata.json") || name.ends_with(".metadata.json.gz");
    match log {
        "_delta_log" => Some((TableFormat::Delta, above)),
        "metadata" if is_list => Some((TableFormat::Iceberg, above)),
        _ => None,
    }
}

fn is_below(file: &str, folder: &str) -> bool {
    let rest = file.strip_prefix(folder);
    folder.is_empty() || rest.is_some_and(|rest| rest.starts_with('/'))
}

impl TableFormat {
    fn advice(self) -> &'static str {
        match self {
            Self::Delta => {
                "is a Delta table, as it has a folder _delta_log. Its files also have the rows \
                 that were changed or deleted, and pqflow doesn't read the log that says which \
                 files count. Export the table to a folder of its own and read that. If rows \
                 were only ever added to it, set all_files = true for the source"
            }
            Self::Iceberg => {
                "is an Iceberg table, as its folder metadata has a *.metadata.json. Its files \
                 also have the rows that were changed or deleted, and pqflow can't read the list \
                 of those that count yet (https://github.com/nandanthakur/pqflow/issues/243). \
                 Export the table to a folder of its own and read that. If rows were only ever \
                 added to it, set all_files = true for the source"
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_is_known_by_its_log() {
        use TableFormat::*;
        for (file, expected) in [
            ("_delta_log/0.json", Some((Delta, ""))),
            ("x/y/_delta_log/0.json", Some((Delta, "x/y"))),
            ("metadata/v1.metadata.json", Some((Iceberg, ""))),
            ("x/metadata/v1.metadata.json.gz", Some((Iceberg, "x"))),
            ("_delta_log", None),
            ("metadata/a.json", None),
            ("v1.metadata.json", None),
            ("my_delta_log/0.json", None),
        ] {
            assert_eq!(table_of(file), expected, "{file}");
        }
    }

    #[test]
    fn a_folder_with_a_longer_name_is_not_in_the_table() {
        let listed = ["x/_delta_log/0.json", "xy/a.csv"].map(String::from);
        assert_eq!(table_with(&listed, |file| file.ends_with(".csv")), None);
    }
}
