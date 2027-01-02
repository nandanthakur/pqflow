//! Model settings are read from a `-- pqflow:` header and from
//! `[models.<name>]`: what each accepts, and the message for every mistake.

use pqflow::internals::config::{Config, ModelSettings};
use pqflow::internals::dag::Dag;
use pqflow::internals::settings::parse_header;
use std::collections::{BTreeMap, BTreeSet};

fn from_toml(settings: &str) -> Result<ModelSettings, String> {
    toml::from_str::<Config>(&format!("[sources]\n[models.m]\n{settings}\n"))
        .map(|cfg| cfg.models.settings["m"].clone())
        .map_err(|e| e.message().trim_end().to_string())
}

/// The first line of the error: the TOML library draws the bad line below it.
fn header_error(lines: &str) -> String {
    let err = parse_header(lines).unwrap_err();
    format!("{err:#}").lines().next().unwrap().to_string()
}

fn in_both(header: &str, config: &str) -> Result<Dag, String> {
    let sql = format!("{header}\nSELECT 1 AS id");
    Dag::from_sql(BTreeMap::from([("m".into(), sql)]), &BTreeSet::new())
        .and_then(|dag| {
            dag.with_settings(&BTreeMap::from([("m".into(), from_toml(config).unwrap())]))
        })
        .map_err(|e| format!("{e:#}"))
}

/// A header value, and the same setting in `[models.<name>]`.
const SAME: &[(&str, &str)] = &[
    ("partition_by=country", r#"partition_by = ["country"]"#),
    (
        "partition_by=country, city",
        r#"partition_by = ["country", "city"]"#,
    ),
    (r#"partition_by="country""#, r#"partition_by = ["country"]"#),
    (r#"partition_by="a, b""#, r#"partition_by = ["a, b"]"#),
    (r#"partition_by=["a", "b"]"#, r#"partition_by = ["a", "b"]"#),
    ("partition_by=2024", r#"partition_by = ["2024"]"#),
    ("materialized=table", r#"materialized = "table""#),
    ("tags=hourly, a-b", r#"tags = ["hourly", "a-b"]"#),
    (
        "materialized=incremental",
        r#"materialized = "incremental""#,
    ),
    (r#"materialized="view""#, r#"materialized = "view""#),
    ("updated_at=ts", r#"updated_at = "ts""#),
    (r#"updated_at="ts""#, r#"updated_at = "ts""#),
    ("updated_at=7", r#"updated_at = "7""#),
    ("lookback=3 days", r#"lookback = "3 days""#),
    (r#"lookback="3 days""#, r#"lookback = "3 days""#),
    (
        r#"refresh=[{ within = "3 days", every = "run" }]"#,
        r#"refresh = [{ within = "3 days", every = "run" }]"#,
    ),
    ("refresh=[]", "refresh = []"),
    ("target_rows_per_file=1000", "target_rows_per_file = 1000"),
    ("target_rows_per_file=+5", "target_rows_per_file = 5"),
    ("on_schema_change=fail", r#"on_schema_change = "fail""#),
    (
        r#"on_schema_change="append_new_columns""#,
        r#"on_schema_change = "append_new_columns""#,
    ),
    ("on_vars_change=append", r#"on_vars_change = "append""#),
    ("full_refresh=false", "full_refresh = false"),
    ("replace=after_tests", r#"replace = "after_tests""#),
    ("memory_limit=512MB", r#"memory_limit = "512MB""#),
    (r#"memory_limit="2 GB""#, r#"memory_limit = "2 GB""#),
    ("keep_snapshots=0", "keep_snapshots = 0"),
    ("keep_snapshots=3", "keep_snapshots = 3"),
    ("compression=zstd(6)", r#"compression = "zstd(6)""#),
    (r#"compression="snappy""#, r#"compression = "snappy""#),
    ("max_row_group_size=100000", "max_row_group_size = 100000"),
    ("max_row_group_size=-1", "max_row_group_size = -1"),
    ("max_row_group_size=1.5", "max_row_group_size = 1.5"),
    (r#"max_row_group_size="5""#, r#"max_row_group_size = "5""#),
    (
        "bloom_filter_columns=a,b",
        r#"bloom_filter_columns = ["a", "b"]"#,
    ),
    ("statistics=chunk", r#"statistics = "chunk""#),
    ("sort_by=day, id DESC", r#"sort_by = ["day", "id DESC"]"#),
    ("unique_key=id", r#"unique_key = ["id"]"#),
    ("max_page_rows=5000", "max_page_rows = 5000"),
    ("writer_version=2.0", r#"writer_version = "2.0""#),
    (r#"writer_version="1.0""#, r#"writer_version = "1.0""#),
    (
        r#"encodings={ id = "delta_binary_packed", n = 1 }"#,
        r#"encodings = { id = "delta_binary_packed", n = 1 }"#,
    ),
    ("cluster=always", r#"cluster = "always""#),
    (r#"cluster="never""#, r#"cluster = "never""#),
];

#[test]
fn a_header_and_the_config_read_a_setting_the_same_way() {
    for (header, config) in SAME {
        let read = parse_header(&format!("-- pqflow: {header}\nSELECT 1"))
            .unwrap_or_else(|e| panic!("{header}: {e:#}"));
        assert_eq!(read, from_toml(config).unwrap(), "{header}");
        assert_ne!(read, ModelSettings::default(), "{header}");
    }
}

const HEADER_ERRORS: &[(&str, &str)] = &[
    ("partition_by", "header line '-- pqflow: partition_by' is not key=value"),
    ("partition_by=", "partition_by '' has an empty column name"),
    ("partition_by=a,,b", "partition_by 'a,,b' has an empty column name"),
    ("partition_by=[]", "partition_by '[]' has an empty column name"),
    (r#"partition_by=[""]"#, r#"partition_by '[""]' has an empty column name"#),
    ("partition_by=[1]", "partition_by entries must be strings, got 1"),
    (r#"partition_by=["a""#, r#"'["a"' is not a TOML string or array: TOML parse error at line 1, column 9"#),
    (r#"partition_by="a"#, r#"'"a' is not a TOML string or array: TOML parse error at line 1, column 7"#),
    ("materialized=", "empty value"),
    ("materialized=tabel", "materialized must be table, incremental or view, got 'tabel'"),
    (r#"materialized="tabel""#, "materialized must be table, incremental or view, got 'tabel'"),
    (r#"materialized="view"#, r#"'"view' is not a TOML string: TOML parse error at line 1, column 10"#),
    ("updated_at=", "empty value"),
    (r#"updated_at="""#, "empty value"),
    (r#"updated_at="ts" x"#, r#"'"ts" x' is not a TOML string: TOML parse error at line 1, column 10"#),
    ("lookback=", "empty value"),
    ("refresh=", r#"'' is not a TOML array of { within = "N days", every = ... } tables: TOML parse error at line 1, column 5"#),
    ("refresh=3 days", r#"'3 days' is not a TOML array of { within = "N days", every = ... } tables: TOML parse error at line 1, column 7"#),
    ("refresh=[1]", r#"'[1]' is not a TOML array of { within = "N days", every = ... } tables: TOML parse error at line 1, column 6"#),
    (r#"refresh=[{ within = "3 days" }]"#, r#"'[{ within = "3 days" }]' is not a TOML array of { within = "N days", every = ... } tables: TOML parse error at line 1, column 6"#),
    (r#"refresh=[{ within = "3 days", every = "run", x = 1 }]"#, r#"'[{ within = "3 days", every = "run", x = 1 }]' is not a TOML array of { within = "N days", every = ... } tables: TOML parse error at line 1, column 42"#),
    ("target_rows_per_file=", "target_rows_per_file must be a positive whole number, got ''"),
    ("target_rows_per_file=0", "target_rows_per_file must be a positive whole number, got '0'"),
    ("target_rows_per_file=-5", "target_rows_per_file must be a positive whole number, got '-5'"),
    ("target_rows_per_file=many", "target_rows_per_file must be a positive whole number, got 'many'"),
    (r#"target_rows_per_file="5""#, r#"target_rows_per_file must be a positive whole number, got '"5"'"#),
    ("on_schema_change=ignore", "on_schema_change must be fail, append_new_columns or widen, got 'ignore'"),
    ("on_vars_change=add", "on_vars_change must be rebuild or append, got 'add'"),
    ("replace=later", "replace must be before_tests or after_tests, got 'later'"),
    ("memory_limit=", "empty value"),
    ("keep_snapshots=", "keep_snapshots must be a whole number of 0 or more, got ''"),
    ("keep_snapshots=-1", "keep_snapshots must be a whole number of 0 or more, got '-1'"),
    ("keep_snapshots=1.5", "keep_snapshots must be a whole number of 0 or more, got '1.5'"),
    ("keep_snapshots=5000000000", "keep_snapshots must be a whole number of 0 or more, got '5000000000'"),
    ("compression=", "empty value"),
    ("bloom_filter_columns=a,", "bloom_filter_columns 'a,' has an empty column name"),
    ("bloom_filter_columns=[true]", "bloom_filter_columns entries must be strings, got true"),
    ("statistics=", "empty value"),
    ("sort_by=a,,b", "sort_by 'a,,b' has an empty column name"),
    ("unique_key=[2]", "unique_key entries must be strings, got 2"),
    ("writer_version=", "empty value"),
    ("encodings=", r#"'' is not a TOML table of column = "encoding": TOML parse error at line 1, column 5"#),
    ("encodings=plain", r#"'plain' is not a TOML table of column = "encoding": TOML parse error at line 1, column 5"#),
    (r#"encodings=["plain"]"#, r#"'["plain"]' is not a TOML table of column = "encoding": TOML parse error at line 1, column 5"#),
    ("cluster=", "empty value"),
    ("tags=", "tags '' has an empty tag"),
    ("tags=a,", "tags 'a,' has an empty tag"),
    ("tags=[1]", "tags entries must be strings, got 1"),
    ("cluster=maybe", "cluster must be always or never, got 'maybe'"),
    ("publish=orders", "publish can be set only in pqflow.toml, under [models.<name>]"),
    ("Partition_by=a", "unknown setting 'Partition_by' in header (expected partition_by, materialized, updated_at, lookback, refresh, target_rows_per_file, on_schema_change, on_vars_change, full_refresh, memory_limit, keep_snapshots, compression, max_row_group_size, bloom_filter_columns, statistics, sort_by, unique_key, delete_missing, max_deleted, delete_when, erase_when, keep_history, late, replace, max_quarantined, max_page_rows, writer_version, encodings, cluster, tags, description or owner)"),
    ("full_refresh=no", "full_refresh must be true or false, got 'no'"),
    ("delete_missing=yes", "delete_missing must be true or false, got 'yes'"),
    ("no_such_key=id", "unknown setting 'no_such_key' in header (expected partition_by, materialized, updated_at, lookback, refresh, target_rows_per_file, on_schema_change, on_vars_change, full_refresh, memory_limit, keep_snapshots, compression, max_row_group_size, bloom_filter_columns, statistics, sort_by, unique_key, delete_missing, max_deleted, delete_when, erase_when, keep_history, late, replace, max_quarantined, max_page_rows, writer_version, encodings, cluster, tags, description or owner)"),
];

#[test]
fn every_mistake_in_a_header_has_its_own_message() {
    for (header, expected) in HEADER_ERRORS {
        let got = header_error(&format!("-- pqflow: {header}\nSELECT 1"));
        assert_eq!(got, *expected, "{header}");
    }
}

const CONFIG_ERRORS: &[(&str, &str)] = &[
    (r#"partition_by = "country""#, r#"invalid type: string "country", expected a sequence"#),
    ("partition_by = [1]", "invalid type: integer `1`, expected a string"),
    (r#"materialized = "tabel""#, "unknown variant `tabel`, expected one of `table`, `incremental`, `view`"),
    ("materialized = 1", "invalid type: integer `1`, expected string or map"),
    ("updated_at = 1", "invalid type: integer `1`, expected a string"),
    ("lookback = 3", "invalid type: integer `3`, expected a string"),
    (r#"refresh = "3 days""#, r#"invalid type: string "3 days", expected a sequence"#),
    (r#"refresh = [{ within = "3 days" }]"#, "missing field `every`"),
    (r#"refresh = [{ within = "3 days", every = "run", x = 1 }]"#, "unknown field `x`, expected `within` or `every`"),
    ("target_rows_per_file = 0", "target_rows_per_file must be a positive whole number, got 0"),
    (r#"target_rows_per_file = "5""#, r#"target_rows_per_file must be a positive whole number, got invalid type: string "5", expected i64"#),
    (r#"on_schema_change = "ignore""#, "unknown variant `ignore`, expected one of `fail`, `append_new_columns`, `widen`"),
    ("keep_snapshots = -1", "keep_snapshots must be a whole number of 0 or more, got -1"),
    (r#"keep_snapshots = "3""#, r#"keep_snapshots must be a whole number of 0 or more, got invalid type: string "3", expected i64"#),
    ("compression = 6", "invalid type: integer `6`, expected a string"),
    (r#"bloom_filter_columns = "id""#, r#"invalid type: string "id", expected a sequence"#),
    ("statistics = true", "invalid type: boolean `true`, expected a string"),
    (r#"sort_by = "id""#, r#"invalid type: string "id", expected a sequence"#),
    (r#"tags = "hourly""#, r#"invalid type: string "hourly", expected a sequence"#),
    (r#"unique_key = "id""#, r#"invalid type: string "id", expected a sequence"#),
    (r#"encodings = "plain""#, r#"invalid type: string "plain", expected a map"#),
    (r#"cluster = "maybe""#, "unknown variant `maybe`, expected `always` or `never`"),
    ("cluster = true", "invalid type: boolean `true`, expected string or map"),
    (r#"partition = ["c"]"#, "unknown field `partition`, expected one of `partition_by`, `materialized`, `updated_at`, `lookback`, `refresh`, `target_rows_per_file`, `on_schema_change`, `on_vars_change`, `full_refresh`, `memory_limit`, `keep_snapshots`, `compression`, `max_row_group_size`, `bloom_filter_columns`, `statistics`, `sort_by`, `unique_key`, `delete_missing`, `max_deleted`, `delete_when`, `erase_when`, `keep_history`, `late`, `replace`, `max_quarantined`, `max_page_rows`, `writer_version`, `encodings`, `cluster`, `tags`, `description`, `owner`, `publish`"),
];

#[test]
fn every_mistake_in_the_config_has_its_own_message() {
    for (config, expected) in CONFIG_ERRORS {
        assert_eq!(from_toml(config).unwrap_err(), *expected, "{config}");
    }
}

#[test]
fn a_setting_twice_in_a_header_or_in_both_places_is_refused() {
    for (header, config) in SAME {
        let key = header.split('=').next().unwrap();
        // The second value is not read, so a bad one does not hide the mistake.
        assert_eq!(
            header_error(&format!("-- pqflow: {header}\n-- pqflow: {key}=\n")),
            format!("{key} is set twice in the header")
        );
        // Settings a header can't hold alone, such as `lookback`, fail before the merge.
        if Dag::from_sql(
            BTreeMap::from([("m".into(), format!("-- pqflow: {header}\nSELECT 1 AS id"))]),
            &BTreeSet::new(),
        )
        .is_ok()
        {
            assert_eq!(
                in_both(&format!("-- pqflow: {header}"), config).unwrap_err(),
                format!("model 'm' sets {key} in both its header and [models.m]; keep one")
            );
        }
    }
}

#[test]
fn settings_from_both_places_are_combined() {
    let dag = in_both(
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts",
        "unique_key = [\"id\"]\nkeep_snapshots = 2",
    )
    .unwrap();
    let model = dag.get("m").unwrap();
    assert_eq!(model.unique_key, ["id"]);
    assert_eq!(model.keep_snapshots, Some(2));
}

#[test]
fn a_header_value_checked_with_the_model_is_named_as_written() {
    for (header, expected) in [
        (
            "max_row_group_size=abc",
            "max_row_group_size must be a positive whole number, got abc",
        ),
        (
            "max_page_rows=\"5\"",
            "max_page_rows must be a positive whole number, got \"5\"",
        ),
        (
            "max_page_rows=",
            "max_page_rows must be a positive whole number, got ",
        ),
        (
            "memory_limit=5",
            "memory_limit must be a string such as \"2GB\" or \"512MB\", got '5'",
        ),
        (
            "writer_version=2",
            "writer_version must be \"1.0\" or \"2.0\", got 2",
        ),
        (
            "encodings={ id = 1 }",
            "encoding for 'id' must be a string such as \"plain\", got 1",
        ),
    ] {
        assert_eq!(
            in_both(&format!("-- pqflow: {header}"), "").unwrap_err(),
            format!("model 'm': {expected}")
        );
    }
}
