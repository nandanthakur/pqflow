//! The `-- pqflow:` header keys: the public list, a sample value for each key,
//! and the `unknown setting` error that is built from the list.

use pqflow::internals::settings::{header_keys, parse_header};

const KEYS: [&str; 32] = [
    "partition_by",
    "materialized",
    "updated_at",
    "lookback",
    "refresh",
    "target_rows_per_file",
    "on_schema_change",
    "on_vars_change",
    "full_refresh",
    "memory_limit",
    "keep_snapshots",
    "compression",
    "max_row_group_size",
    "bloom_filter_columns",
    "statistics",
    "sort_by",
    "unique_key",
    "delete_missing",
    "max_deleted",
    "delete_when",
    "erase_when",
    "keep_history",
    "late",
    "replace",
    "max_quarantined",
    "max_page_rows",
    "writer_version",
    "encodings",
    "cluster",
    "tags",
    "description",
    "owner",
];

const SAMPLES: [(&str, &str); 32] = [
    ("partition_by", "partition_by=country"),
    ("materialized", "materialized=table"),
    ("updated_at", "updated_at=ts"),
    ("lookback", "lookback=\"3 days\""),
    (
        "refresh",
        "refresh=[{ within = \"3 days\", every = \"run\" }]",
    ),
    ("target_rows_per_file", "target_rows_per_file=1000"),
    ("on_schema_change", "on_schema_change=fail"),
    ("on_vars_change", "on_vars_change=append"),
    ("full_refresh", "full_refresh=false"),
    ("memory_limit", "memory_limit=\"512MB\""),
    ("keep_snapshots", "keep_snapshots=1"),
    ("compression", "compression=zstd(6)"),
    ("max_row_group_size", "max_row_group_size=100000"),
    (
        "bloom_filter_columns",
        "bloom_filter_columns=[\"customer_id\"]",
    ),
    ("statistics", "statistics=chunk"),
    ("sort_by", "sort_by=[\"order_date\", \"customer_id DESC\"]"),
    ("unique_key", "unique_key=[\"id\"]"),
    ("delete_missing", "delete_missing=true"),
    ("max_deleted", "max_deleted=20%"),
    ("delete_when", "delete_when=\"status = 'gone'\""),
    ("erase_when", "erase_when=\"is_erased\""),
    ("keep_history", "keep_history=true"),
    ("late", "late=\"7 days\""),
    ("replace", "replace=after_tests"),
    ("max_quarantined", "max_quarantined=5%"),
    ("max_page_rows", "max_page_rows=5000"),
    ("writer_version", "writer_version=2.0"),
    ("encodings", "encodings={ id = \"delta_binary_packed\" }"),
    ("cluster", "cluster=always"),
    ("tags", "tags=hourly,finance"),
    ("description", "description=\"One row per order, in euros\""),
    ("owner", "owner=finance"),
];

const EXPECTED_LIST: &str = "partition_by, materialized, updated_at, lookback, refresh, \
    target_rows_per_file, on_schema_change, on_vars_change, full_refresh, memory_limit, keep_snapshots, compression, \
    max_row_group_size, bloom_filter_columns, statistics, sort_by, unique_key, delete_missing, \
    max_deleted, delete_when, erase_when, keep_history, late, replace, max_quarantined, max_page_rows, \
    writer_version, encodings, cluster, tags, description or owner";

#[test]
fn header_keys_are_these_keys_in_parser_order() {
    assert_eq!(header_keys(), KEYS);
}

#[test]
fn every_key_has_a_sample_that_parses() {
    let sample_keys: Vec<&str> = SAMPLES.iter().map(|(key, _)| *key).collect();
    assert_eq!(sample_keys, KEYS);
    for (key, line) in SAMPLES {
        let sql = format!("-- pqflow: {line}\nSELECT 1");
        let result = parse_header(&sql);
        assert!(result.is_ok(), "{key}: {:#}", result.unwrap_err());
    }
}

#[test]
fn an_unknown_setting_is_rejected() {
    let err = parse_header("-- pqflow: no_such_key=id").unwrap_err();
    assert!(
        format!("{err:#}").contains("unknown setting 'no_such_key'"),
        "{err:#}"
    );
}

#[test]
fn unknown_setting_error_lists_exactly_the_header_keys() {
    let err = parse_header("-- pqflow: no_such_key=id").unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains(&format!("expected {EXPECTED_LIST})")),
        "{message}"
    );
}
