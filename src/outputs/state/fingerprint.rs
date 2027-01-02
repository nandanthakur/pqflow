//! A model's fingerprint covers its SQL and the settings that decide its output. A
//! setting added later is hashed only when it is set, so an upgrade doesn't rebuild
//! the models that don't use it. The hashes are pinned in this module's tests.

use crate::project::dag::Model;
use crate::project::quarantine::{Quarantine, Rule};
use crate::project::settings::{without_notes, Late, Materialization, ParquetWrite};
use crate::util::sql::without_layout;
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};

/// A stable text for the parts of a model's definition that decide its output.
/// A hash that differs between Rust versions only causes one rebuild.
///
/// The patterns name every field, without `..`, so a new setting doesn't compile until
/// it is hashed here or left out with a reason. Hash it only when it is set: a changed
/// hash rebuilds every model that has it.
pub(super) fn fingerprint(model: &Model) -> String {
    let Model {
        sql,
        partition_by,
        materialization,
        lookback_days,
        refresh,
        target_rows_per_file,
        parquet,
        sort_by,
        unique_key,
        deletes,
        // As with `max` below.
        max_deleted: _,
        erase_when,
        keep_history,
        history_of,
        by_value,
        late,
        quarantine:
            Quarantine {
                rules,
                // It fails a run, which then has no entry. What a finished one wrote is right
                // with any.
                max: _,
            },
        needed_vars,
        // Part of `needed_vars` too.
        key_marks: _,
        missing_key: _,
        exact_decimals,
        // The key the fingerprint is saved under.
        name: _,
        // A model that moves to another folder is the same.
        path: _,
        // What it says is in `sql`.
        shared: _,
        // They only say what `--select` picks and what the catalog shows; `without_notes` leaves
        // their lines out of the SQL.
        tags: _,
        about: _,
        // They follow from the SQL. What the tables hold is compared by `Inputs`.
        deps: _,
        sources: _,
        clocks: _,
        // This model's part of `needed_vars`.
        variables: _,
        vars: _,
        // Whether an append with new columns fails or adds them. One that failed has no
        // entry, so it runs again, and what a finished one wrote is right with either.
        on_schema_change: _,
        // Whether new values rebuild the output or add to it. The values are hashed.
        on_vars_change: _,
        // Whether the output may be rebuilt, not what it is.
        full_refresh: _,
        // When the output is replaced, not what it is.
        replace: _,
        // How the model is run, not what it writes.
        memory_limit: _,
        cluster: _,
        // Copies of the output, apart from it. `State::published` tracks the second one.
        keep_snapshots: _,
        publish: _,
        // How the rows are read, and not which ones a whole build has.
        keeps: _,
        // Already merged into the settings above.
        header: _,
    } = model;
    let ParquetWrite {
        max_page_rows,
        writer_version,
        encodings,
        // `legacy_parquet_text` hashes them.
        compression: _,
        max_row_group_size: _,
        bloom_filter_columns: _,
        statistics: _,
    } = parquet;
    let mut hasher = DefaultHasher::new();
    let definition = (
        without_notes(sql),
        partition_by,
        materialization,
        lookback_days,
        refresh,
        target_rows_per_file,
    );
    format!("{definition:?}").hash(&mut hasher);
    // Only when set, so models without these keep their fingerprint.
    if let Some(text) = legacy_parquet_text(parquet) {
        text.hash(&mut hasher);
    }
    let later = (max_page_rows, writer_version, encodings);
    if later != (&None, &None, &None) {
        format!("{later:?}").hash(&mut hasher);
    }
    // Rebuilds once a table whose files don't record their partition types. An
    // incremental model runs every time anyway, and a new fingerprint would
    // make `refresh` forget its times.
    if !partition_by.is_empty() && *materialization == Materialization::Table {
        "partition types".hash(&mut hasher);
    }
    if !sort_by.is_empty() {
        format!("{sort_by:?}").hash(&mut hasher);
    }
    if !unique_key.is_empty() {
        format!("{unique_key:?}").hash(&mut hasher);
    }
    if deletes.any() {
        format!("{deletes:?}").hash(&mut hasher);
    }
    if let Some(when) = erase_when {
        format!("erase {when}").hash(&mut hasher);
    }
    if *keep_history {
        "history".hash(&mut hasher);
    }
    if !history_of.is_empty() {
        format!("history of {history_of:?}").hash(&mut hasher);
    }
    if *by_value {
        "by value".hash(&mut hasher);
    }
    match late {
        Some(Late::Days(days)) => format!("late {days}").hash(&mut hasher),
        Some(Late::Number(number)) => format!("late number {number}").hash(&mut hasher),
        None => {}
    }
    if !rules.is_empty() {
        // The condition follows from the other two.
        let rules = rules
            .iter()
            .map(|Rule { column, check, .. }| (column, check));
        format!("{:?}", rules.collect::<Vec<_>>()).hash(&mut hasher);
    }
    if !needed_vars.is_empty() {
        format!("{:?}", canonical_vars(model)).hash(&mut hasher);
    }
    // It can change any model's numbers, and those of the views it reads. Every model has it.
    if *exact_decimals {
        "exact decimals".hash(&mut hasher);
    }
    format!("{:016x}", hasher.finish())
}

/// The key of the SQL in `parts`; the other ones are settings.
pub(super) const SQL: &str = "sql";

/// A hash of each part of the definition that is set, by the name of its setting. They only
/// say which one has changed: `fingerprint` decides whether any has. Variables are not here, as
/// the state has their values.
pub(super) fn parts(model: &Model) -> BTreeMap<String, String> {
    let parquet = &model.parquet;
    let rules = model.quarantine.rules.iter();
    let checks: Vec<_> = rules.map(|rule| (&rule.column, &rule.check)).collect();
    let is_table = model.materialization == Materialization::Table;
    let parts: [(&str, Option<String>); 21] = [
        (SQL, Some(without_notes(&model.sql).to_string())),
        (
            "partition_by",
            text_of(&model.partition_by, model.partition_by.is_empty()),
        ),
        ("materialized", text_of(&model.materialization, is_table)),
        ("lookback", model.lookback_days.map(|days| days.to_string())),
        ("refresh", text_of(&model.refresh, model.refresh.is_none())),
        (
            "target_rows_per_file",
            model.target_rows_per_file.map(|rows| rows.to_string()),
        ),
        (
            "compression",
            text_of(&parquet.compression, parquet.compression.is_none()),
        ),
        (
            "max_row_group_size",
            text_of(
                &parquet.max_row_group_size,
                parquet.max_row_group_size.is_none(),
            ),
        ),
        (
            "bloom_filter_columns",
            text_of(
                &parquet.bloom_filter_columns,
                parquet.bloom_filter_columns.is_none(),
            ),
        ),
        (
            "statistics",
            text_of(&parquet.statistics, parquet.statistics.is_none()),
        ),
        (
            "max_page_rows",
            text_of(&parquet.max_page_rows, parquet.max_page_rows.is_none()),
        ),
        (
            "writer_version",
            text_of(&parquet.writer_version, parquet.writer_version.is_none()),
        ),
        (
            "encodings",
            text_of(&parquet.encodings, parquet.encodings.is_none()),
        ),
        ("sort_by", text_of(&model.sort_by, model.sort_by.is_empty())),
        (
            "unique_key",
            text_of(&model.unique_key, model.unique_key.is_empty()),
        ),
        ("delete_missing", model.deletes.missing.then(String::new)),
        ("delete_when", model.deletes.when.clone()),
        ("erase_when", model.erase_when.clone()),
        (
            "keep_history",
            model.keep_history.then(|| model.history_of.join(",")),
        ),
        (
            "late",
            model.late.map(|late| match late {
                Late::Days(days) => days.to_string(),
                Late::Number(number) => format!("number {number}"),
            }),
        ),
        ("exact_decimals", model.exact_decimals.then(String::new)),
    ];
    let checks = (
        "severity = \"quarantine\"",
        text_of(&checks, checks.is_empty()),
    );
    let set = parts.into_iter().chain([checks]);
    set.filter_map(|(name, text)| Some((name.to_string(), hash_of(&text?))))
        .collect()
}

fn text_of(part: &impl std::fmt::Debug, is_unset: bool) -> Option<String> {
    (!is_unset).then(|| format!("{part:?}"))
}

fn hash_of(text: &str) -> String {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// The text hashed for the Parquet options of M25, as `ParquetWrite`'s derived
/// `Debug` printed it before later options existed; `None` when none is set.
fn legacy_parquet_text(parquet: &ParquetWrite) -> Option<String> {
    let ParquetWrite {
        compression,
        max_row_group_size,
        bloom_filter_columns,
        statistics,
        // Later than M25: `fingerprint` hashes them.
        max_page_rows: _,
        writer_version: _,
        encodings: _,
    } = parquet;
    let set = (
        compression,
        max_row_group_size,
        bloom_filter_columns,
        statistics,
    );
    (set != (&None, &None, &None, &None)).then(|| {
        format!(
            "ParquetWrite {{ compression: {:?}, max_row_group_size: {:?}, \
             bloom_filter_columns: {:?}, statistics: {:?} }}",
            set.0, set.1, set.2, set.3
        )
    })
}

pub(super) fn canonical_vars(model: &Model) -> BTreeMap<String, String> {
    model
        .needed_vars
        .iter()
        .map(|(k, v)| (k.clone(), v.canonical()))
        .collect()
}

/// SQL that doesn't tokenize is hashed as it is written; the DAG has parsed it before.
pub(super) fn sql_hash(model: &Model) -> String {
    let mut hasher = DefaultHasher::new();
    without_layout(&model.sql)
        .unwrap_or_else(|_| model.sql.clone())
        .hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::project::dag::Dag;
    use std::collections::{BTreeMap as Map, BTreeSet};

    pub(in crate::outputs::state) fn model(name: &str, sql: &str) -> Model {
        let dag = Dag::from_sql(
            Map::from([(name.to_string(), sql.to_string())]),
            &BTreeSet::from(["orders".to_string()]),
        )
        .unwrap();
        dag.get(name).unwrap().clone()
    }

    #[test]
    fn a_model_without_parquet_options_keeps_its_fingerprint() {
        assert_eq!(
            fingerprint(&model("m", "SELECT 1 FROM orders")),
            "17ab1b1ccb4d8310"
        );
    }

    /// Another hash would warn about every incremental model once.
    #[test]
    fn the_sql_hash_stays_the_same() {
        assert_eq!(
            sql_hash(&model("m", "SELECT 1 FROM orders")),
            "81cfdc2e53dae077"
        );
    }

    /// The fingerprint hashes `Debug` text, so renaming a type, variant or
    /// field it covers would rebuild every user's models. A failure here means
    /// that, not that the expected values need updating.
    #[test]
    fn models_with_settings_keep_their_fingerprints() {
        for (settings, expected) in [
            (vec!["partition_by=country"], "fba5d234259cbb1f"),
            (
                vec!["sort_by=[\"id\", \"country DESC\"]"],
                "28d82f8501350d23",
            ),
            (vec!["materialized=view"], "7b04fa129ec4df66"),
            (
                vec!["materialized=incremental", "updated_at=ts"],
                "da1c24273a9a855a",
            ),
            (
                vec![
                    "materialized=incremental",
                    "updated_at=ts",
                    "target_rows_per_file=1000",
                ],
                "3e778ac200cf4446",
            ),
            (
                vec!["materialized=incremental", "updated_at=ts", "unique_key=id"],
                "4af6bcc8f375e0d9",
            ),
            (
                vec![
                    "materialized=incremental",
                    "updated_at=ts",
                    "partition_by=day",
                    "lookback=3 days",
                ],
                "50cf85544db86934",
            ),
            (
                vec![
                    "materialized=incremental",
                    "updated_at=ts",
                    "partition_by=day",
                    "refresh=[{ within = \"3 days\", every = \"run\" }, \
                     { within = \"30 days\", every = \"7 days\" }]",
                ],
                "de7ee47987c30115",
            ),
            (
                vec![
                    "compression=zstd(6)",
                    "max_row_group_size=1000",
                    "bloom_filter_columns=id",
                    "statistics=page",
                ],
                "6685adf8cbafa774",
            ),
            (
                vec![
                    "max_page_rows=100",
                    "writer_version=2.0",
                    "encodings={ id = \"delta_binary_packed\" }",
                ],
                "11ce66f6ce087b02",
            ),
        ] {
            let header: String = settings
                .iter()
                .map(|s| format!("-- pqflow: {s}\n"))
                .collect();
            let model = model("m", &format!("{header}SELECT id FROM orders"));
            assert_eq!(fingerprint(&model), expected, "{settings:?}");
        }
    }

    #[test]
    fn a_model_with_variables_keeps_its_fingerprint() {
        let vars = toml::from_str("country = \"DE\"\nyear = 2026\nrate = 0.5\nall = true").unwrap();
        let dag = Dag::from_sql(
            Map::from([(
                "m".to_string(),
                "SELECT $country, $year, $rate, $all FROM orders".to_string(),
            )]),
            &BTreeSet::from(["orders".to_string()]),
        )
        .unwrap()
        .with_vars(&crate::project::vars::from_config(&vars).unwrap());
        assert_eq!(fingerprint(dag.get("m").unwrap()), "5889dc4b3b7c1f90");
    }

    #[test]
    fn the_checks_for_the_quarantine_are_hashed_only_when_there_are_any() {
        let checked = |bad: &str| {
            let mut m = model("m", "SELECT 1 FROM orders");
            m.quarantine.rules = vec![Rule {
                column: "id".to_string(),
                check: crate::project::config::Check::Pattern(bad.to_string()),
                bad_row: String::new(),
            }];
            fingerprint(&m)
        };
        assert_eq!(checked("^a"), "b6e2ac0389aa71bc");
        assert_ne!(checked("^a"), checked("^b"));
    }

    /// Models that set M25 options keep their fingerprint when later options
    /// exist, so the text hashed for them is pinned.
    #[test]
    fn m25_options_keep_their_hashed_text() {
        let mut m = model("m", "SELECT 1 FROM orders");
        m.parquet.compression = Some("zstd(6)".parse().unwrap());
        m.parquet.max_row_group_size = Some(1000);
        m.parquet.bloom_filter_columns = Some(vec!["id".into()]);
        m.parquet.statistics = Some("page".parse().unwrap());
        assert_eq!(
            legacy_parquet_text(&m.parquet).unwrap(),
            "ParquetWrite { compression: Some(Zstd(6)), max_row_group_size: Some(1000), \
             bloom_filter_columns: Some([\"id\"]), statistics: Some(Page) }"
        );
    }

    #[test]
    fn each_new_parquet_option_changes_the_fingerprint() {
        let plain = model("m", "SELECT 1 FROM orders");
        let mut pages = plain.clone();
        pages.parquet.max_page_rows = Some(100);
        let mut version = plain.clone();
        version.parquet.writer_version = Some("2.0".parse().unwrap());
        let mut encoded = plain.clone();
        encoded.parquet.encodings = Some(BTreeMap::from([(
            "id".to_string(),
            crate::project::settings::Encoding::DeltaBinaryPacked,
        )]));
        let prints: BTreeSet<String> = [&plain, &pages, &version, &encoded]
            .into_iter()
            .map(fingerprint)
            .collect();
        assert_eq!(prints.len(), 4);
    }

    #[test]
    fn a_parquet_option_changes_the_fingerprint() {
        let plain = model("m", "SELECT 1 FROM orders");
        let mut tuned = plain.clone();
        tuned.parquet.compression = Some("snappy".parse().unwrap());
        assert_ne!(fingerprint(&plain), fingerprint(&tuned));
    }
}
