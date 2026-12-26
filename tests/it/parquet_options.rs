use crate::common::TempProject;
use datafusion::parquet::basic::{Compression, Encoding};
use datafusion::parquet::file::metadata::{
    PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::prelude::*;
use pqflow::internals::catalog::{catalog, to_json};
use pqflow::internals::compact::compact;
use pqflow::internals::event::Events;
use pqflow::internals::load_project;
use pqflow::internals::runner::{self, RunOptions};
use std::fs::File;
use std::path::{Path, PathBuf};

const SELECT: &str = "SELECT id, ts, day, country FROM src";

/// (id, day of January 2026, country). `ts` and `day` are that day.
type Row = (i64, u32, &'static str);

async fn write_src(project: &TempProject, rows: &[Row]) {
    let path = project.path().join("data/src.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    let values = rows
        .iter()
        .map(|(id, day, country)| {
            format!(
                "({id}, TIMESTAMP '2026-01-{day:02} 00:00:00', DATE '2026-01-{day:02}', \
                 '{country}')"
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "COPY (SELECT * FROM (VALUES {values}) AS t(id, ts, day, country)) TO '{}' \
         STORED AS PARQUET",
        path.display()
    );
    SessionContext::new()
        .sql(&sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

fn rows(count: i64) -> Vec<Row> {
    (1..=count)
        .map(|i| (i, (i % 5) as u32 + 1, if i % 2 == 0 { "SE" } else { "DK" }))
        .collect()
}

/// A project over the source `src`; `top` goes before `[sources]`.
async fn project(top: &str, models: &[(&str, &str)], data: &[Row]) -> TempProject {
    let project = TempProject::new();
    project.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n{top}\n[sources]\nsrc = \"data/src.parquet\"\n"),
    );
    for (name, sql) in models {
        project.write(&format!("models/{name}.sql"), sql);
    }
    write_src(&project, data).await;
    project
}

async fn run(project: &TempProject) -> anyhow::Result<Vec<pqflow::internals::report::ModelStats>> {
    let (cfg, dag) = load_project(project.path())?;
    runner::run_with(project.path(), &cfg, &dag, &RunOptions::default()).await
}

fn load_error(project: &TempProject) -> String {
    format!("{:#}", load_project(project.path()).unwrap_err())
}

fn files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else if path.extension().is_some_and(|e| e == "parquet") {
            found.push(path);
        }
    }
    found.sort();
    found
}

fn out(project: &TempProject, name: &str) -> PathBuf {
    project.path().join("out").join(name)
}

/// What the footer of one Parquet file says.
struct Footer {
    codecs: Vec<Compression>,
    group_rows: Vec<i64>,
    /// Per row group: the columns that have a bloom filter.
    bloom: Vec<Vec<String>>,
    /// Per column chunk: whether it has statistics.
    stats: Vec<bool>,
}

fn footer(path: &Path) -> Footer {
    let reader = SerializedFileReader::new(File::open(path).unwrap()).unwrap();
    let meta = reader.metadata();
    let mut footer = Footer {
        codecs: vec![],
        group_rows: vec![],
        bloom: vec![],
        stats: vec![],
    };
    for group in meta.row_groups() {
        footer.group_rows.push(group.num_rows());
        footer.bloom.push(
            group
                .columns()
                .iter()
                .filter(|c| c.bloom_filter_offset().is_some())
                .map(|c| c.column_path().string())
                .collect(),
        );
        for column in group.columns() {
            footer.codecs.push(column.compression());
            footer.stats.push(column.statistics().is_some());
        }
    }
    footer
}

/// The codec's name; a file's footer does not record the level.
fn codec(setting: &str) -> &'static str {
    match setting.split('(').next().unwrap() {
        "zstd" => "ZSTD",
        "gzip" => "GZIP",
        "snappy" => "SNAPPY",
        other => panic!("no codec for {other}"),
    }
}

fn name(compression: &Compression) -> String {
    format!("{compression:?}")
        .split('(')
        .next()
        .unwrap()
        .to_string()
}

fn all_codecs(dir: &Path, setting: &str) {
    let found = files(dir);
    assert!(!found.is_empty(), "no files under {}", dir.display());
    for file in found {
        let footer = footer(&file);
        assert!(
            footer.codecs.iter().all(|c| name(c) == codec(setting)),
            "{}: {:?}",
            file.display(),
            footer.codecs
        );
    }
}

#[tokio::test]
async fn header_codec_row_groups_and_bloom_filter_on_a_single_file() {
    let header = "-- pqflow: compression=zstd(6)\n-- pqflow: max_row_group_size=10\n\
                  -- pqflow: bloom_filter_columns=[\"id\"]\n";
    let project = project("", &[("m", &format!("{header}{SELECT}"))], &rows(50)).await;
    run(&project).await.unwrap();

    let file = out(&project, "m.parquet");
    let footer = footer(&file);
    assert!(footer.codecs.iter().all(|c| name(c) == "ZSTD"));
    assert!(footer.group_rows.len() > 1);
    assert!(footer.group_rows.iter().all(|n| *n <= 10));
    assert!(footer.bloom.iter().all(|b| b == &["id".to_string()]));
}

#[tokio::test]
async fn config_codec_and_statistics_levels() {
    let project = project(
        "",
        &[
            ("none", SELECT),
            ("chunk", SELECT),
            ("page", SELECT),
            ("snappy", SELECT),
        ],
        &rows(10),
    )
    .await;
    project.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nsrc = \"data/src.parquet\"\n\
         [models.none]\nstatistics = \"none\"\n\
         [models.chunk]\nstatistics = \"chunk\"\n\
         [models.page]\nstatistics = \"page\"\n\
         [models.snappy]\ncompression = \"snappy\"\n",
    );
    run(&project).await.unwrap();

    assert!(footer(&out(&project, "none.parquet"))
        .stats
        .iter()
        .all(|s| !s));
    for name in ["chunk", "page"] {
        let stats = footer(&out(&project, &format!("{name}.parquet"))).stats;
        assert!(stats.iter().all(|s| *s), "{name}");
    }
    let snappy = footer(&out(&project, "snappy.parquet"));
    assert!(snappy.codecs.iter().all(|c| name(c) == "SNAPPY"));
}

#[tokio::test]
async fn top_level_values_apply_unless_the_model_sets_its_own() {
    let project = project(
        "compression = \"zstd(6)\"\nmax_row_group_size = 10\nstatistics = \"none\"",
        &[
            ("inherits", SELECT),
            ("own", &format!("-- pqflow: compression=snappy\n{SELECT}")),
        ],
        &rows(30),
    )
    .await;
    run(&project).await.unwrap();

    let inherits = footer(&out(&project, "inherits.parquet"));
    assert!(inherits.codecs.iter().all(|c| name(c) == "ZSTD"));
    assert!(inherits.group_rows.iter().all(|n| *n <= 10));
    assert!(inherits.stats.iter().all(|s| !s));
    let own = footer(&out(&project, "own.parquet"));
    assert!(own.codecs.iter().all(|c| name(c) == "SNAPPY"));
    assert!(own.group_rows.iter().all(|n| *n <= 10));
}

#[tokio::test]
async fn partitioned_and_chunked_outputs_use_the_options() {
    let header = "-- pqflow: partition_by=country\n-- pqflow: compression=gzip(3)\n\
                  -- pqflow: bloom_filter_columns=id\n";
    let chunked = format!("{header}-- pqflow: target_rows_per_file=4\n{SELECT}");
    let project = project(
        "",
        &[
            ("parts", &format!("{header}{SELECT}")),
            ("chunks", &chunked),
        ],
        &rows(20),
    )
    .await;
    run(&project).await.unwrap();

    for name in ["parts", "chunks"] {
        let dir = out(&project, name);
        all_codecs(&dir, "gzip(3)");
        for file in files(&dir) {
            assert!(footer(&file).bloom.iter().all(|b| b == &["id".to_string()]));
        }
    }
    assert!(files(&out(&project, "chunks")).len() > files(&out(&project, "parts")).len());
}

#[tokio::test]
async fn an_appended_file_uses_the_current_settings() {
    let header = "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n";
    let model = |codec: &str| format!("{header}-- pqflow: compression={codec}\n{SELECT}");
    let project = project("", &[("m", &model("snappy"))], &rows(5)).await;
    run(&project).await.unwrap();
    project.write("models/m.sql", &model("gzip(3)"));
    let mut more = rows(5);
    more.push((100, 20, "SE"));
    write_src(&project, &more).await;
    run(&project).await.unwrap();

    let codecs: Vec<String> = files(&out(&project, "m"))
        .iter()
        .map(|f| name(&footer(f).codecs[0]))
        .collect();
    assert_eq!(codecs.len(), 2);
    assert!(codecs.contains(&"SNAPPY".to_string()));
    assert!(codecs.contains(&"GZIP".to_string()));
}

#[tokio::test]
async fn lookback_and_refresh_rewrites_use_the_current_settings() {
    for window in [
        "-- pqflow: lookback=\"3 days\"\n",
        "-- pqflow: refresh=[{ within = \"3 days\", every = \"run\" }]\n",
    ] {
        let header = format!(
            "-- pqflow: materialized=incremental\n-- pqflow: updated_at=ts\n\
             -- pqflow: partition_by=day\n{window}"
        );
        let model = |codec: &str| format!("{header}-- pqflow: compression={codec}\n{SELECT}");
        let project = project("", &[("m", &model("snappy"))], &rows(10)).await;
        run(&project).await.unwrap();
        project.write("models/m.sql", &model("gzip(3)"));
        // Day 5's rows change, so only that partition is rewritten.
        let changed: Vec<Row> = rows(10)
            .into_iter()
            .map(|(id, day, c)| (id, day, if day == 5 { "XX" } else { c }))
            .collect();
        write_src(&project, &changed).await;
        run(&project).await.unwrap();

        all_codecs(&out(&project, "m").join("day=2026-01-05"), "gzip(3)");
        all_codecs(&out(&project, "m").join("day=2026-01-04"), "snappy");
    }
}

#[tokio::test]
async fn compact_writes_with_the_current_settings() {
    let header = "-- pqflow: partition_by=country\n";
    let project = project(
        "",
        &[(
            "m",
            &format!("{header}-- pqflow: compression=snappy\n{SELECT}"),
        )],
        &rows(20),
    )
    .await;
    run(&project).await.unwrap();
    project.write(
        "models/m.sql",
        &format!(
            "{header}-- pqflow: compression=gzip(3)\n-- pqflow: max_row_group_size=3\n\
             -- pqflow: bloom_filter_columns=id\n{SELECT}"
        ),
    );
    let (cfg, dag) = load_project(project.path()).unwrap();
    compact(project.path(), &cfg, &dag, None, &Events::default())
        .await
        .unwrap();

    let dir = out(&project, "m");
    all_codecs(&dir, "gzip(3)");
    for file in files(&dir) {
        let footer = footer(&file);
        assert!(footer.group_rows.iter().all(|n| *n <= 3));
        assert!(footer.bloom.iter().all(|b| b == &["id".to_string()]));
    }
}

#[tokio::test]
async fn bad_settings_fail_at_load_naming_the_model() {
    for (setting, value) in [
        ("compression", "\"zstd-fast\""),
        ("statistics", "\"sometimes\""),
        ("max_row_group_size", "0"),
        ("max_row_group_size", "-5"),
        ("max_row_group_size", "2.5"),
        ("bloom_filter_columns", "[]"),
    ] {
        let project = project("", &[("m", SELECT)], &rows(3)).await;
        project.write(
            "pqflow.toml",
            &format!("[sources]\nsrc = \"data/src.parquet\"\n[models.m]\n{setting} = {value}\n"),
        );
        let error = load_error(&project);
        assert!(
            error.contains("model 'm'") && error.contains(setting),
            "{setting} {value}: {error}"
        );
    }
}

#[tokio::test]
async fn bad_header_values_name_the_model() {
    for (setting, value) in [
        ("compression", "zstd-fast"),
        ("statistics", "sometimes"),
        ("max_row_group_size", "0"),
        ("max_row_group_size", "-5"),
        ("max_row_group_size", "2.5"),
        ("bloom_filter_columns", "[]"),
        ("bloom_filter_columns", "[1]"),
    ] {
        let sql = format!("-- pqflow: {setting}={value}\n{SELECT}");
        let project = project("", &[("m", &sql)], &rows(3)).await;
        let error = load_error(&project);
        assert!(
            error.contains("model 'm'") && error.contains(setting),
            "{setting} {value}: {error}"
        );
        assert!(
            !error.contains("partition_by"),
            "{setting} {value}: {error}"
        );
    }
}

#[tokio::test]
async fn a_bad_top_level_value_names_pqflow_toml() {
    let project = project("compression = \"zstd-fast\"", &[("m", SELECT)], &rows(3)).await;
    assert!(load_error(&project).contains("pqflow.toml"));
    let project = project_with_rows_zero().await;
    assert!(load_error(&project).contains("max_row_group_size"));
}

async fn project_with_rows_zero() -> TempProject {
    project("max_row_group_size = 0", &[("m", SELECT)], &rows(3)).await
}

#[tokio::test]
async fn a_view_cannot_set_an_option_but_ignores_top_level_ones() {
    let project = project(
        "compression = \"zstd(6)\"",
        &[("v", &format!("-- pqflow: materialized=view\n{SELECT}"))],
        &rows(3),
    )
    .await;
    let (_, dag) = load_project(project.path()).unwrap();
    assert_eq!(dag.get("v").unwrap().parquet.compression, None);

    project.write(
        "models/v.sql",
        &format!("-- pqflow: materialized=view\n-- pqflow: statistics=none\n{SELECT}"),
    );
    assert!(load_error(&project).contains("model 'v'"));
}

#[tokio::test]
async fn a_setting_in_the_header_and_the_config_is_an_error() {
    let project = project(
        "",
        &[("m", &format!("-- pqflow: compression=snappy\n{SELECT}"))],
        &rows(3),
    )
    .await;
    project.write(
        "pqflow.toml",
        "[sources]\nsrc = \"data/src.parquet\"\n[models.m]\ncompression = \"snappy\"\n",
    );
    assert!(load_error(&project).contains("model 'm'"));
}

#[tokio::test]
async fn a_bloom_column_the_output_lacks_fails_and_keeps_the_old_output() {
    let project = project("", &[("m", SELECT)], &rows(5)).await;
    run(&project).await.unwrap();
    let file = out(&project, "m.parquet");
    let before = std::fs::read(&file).unwrap();

    project.write(
        "models/m.sql",
        &format!("-- pqflow: bloom_filter_columns=nope\n{SELECT}"),
    );
    let error = format!("{:#}", run(&project).await.unwrap_err());
    assert!(
        error.contains("model 'm'") && error.contains("nope"),
        "{error}"
    );
    assert_eq!(std::fs::read(&file).unwrap(), before);
}

#[tokio::test]
async fn a_bloom_column_that_is_a_partition_column_fails() {
    let model = "-- pqflow: partition_by=country\n-- pqflow: bloom_filter_columns=country\n";
    let project = project("", &[("m", &format!("{model}{SELECT}"))], &rows(5)).await;
    let error = format!("{:#}", run(&project).await.unwrap_err());
    assert!(
        error.contains("model 'm'") && error.contains("country"),
        "{error}"
    );
}

#[tokio::test]
async fn compact_checks_bloom_columns_before_writing() {
    let project = project(
        "",
        &[(
            "m",
            "-- pqflow: partition_by=country\nSELECT id, ts, day, country FROM src",
        )],
        &rows(5),
    )
    .await;
    run(&project).await.unwrap();
    let before = files(&out(&project, "m"));
    project.write(
        "models/m.sql",
        &format!("-- pqflow: partition_by=country\n-- pqflow: bloom_filter_columns=nope\n{SELECT}"),
    );
    let (cfg, dag) = load_project(project.path()).unwrap();
    let error = format!(
        "{:#}",
        compact(project.path(), &cfg, &dag, None, &Events::default())
            .await
            .unwrap_err()
    );
    assert!(error.contains("nope"), "{error}");
    assert_eq!(files(&out(&project, "m")), before);
}

fn fingerprint(project: &TempProject) -> String {
    let text = std::fs::read_to_string(project.path().join("out/.pqflow-state.toml")).unwrap();
    let table: toml::Table = toml::from_str(&text).unwrap();
    format!("{table:?}")
}

#[tokio::test]
async fn a_changed_setting_changes_the_fingerprint_and_reruns_the_model() {
    let project = project("", &[("m", SELECT), ("plain", SELECT)], &rows(5)).await;
    let options = RunOptions {
        skip_up_to_date: true,
        ..RunOptions::default()
    };
    let go = || async {
        let (cfg, dag) = load_project(project.path()).unwrap();
        runner::run_with(project.path(), &cfg, &dag, &options)
            .await
            .unwrap()
    };
    go().await;
    let first = fingerprint(&project);
    let again = go().await;
    assert!(again.is_empty());
    assert_eq!(fingerprint(&project), first);

    project.write(
        "models/m.sql",
        &format!("-- pqflow: compression=snappy\n{SELECT}"),
    );
    let third = go().await;
    let names: Vec<&str> = third.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["m"]);
    assert_ne!(fingerprint(&project), first);
}

#[tokio::test]
async fn the_catalog_shows_effective_values() {
    let project = project(
        "compression = \"zstd(6)\"\nbloom_filter_columns = [\"id\", \"id\"]",
        &[
            ("m", SELECT),
            ("own", &format!("-- pqflow: statistics=none\n{SELECT}")),
        ],
        &rows(3),
    )
    .await;
    let (cfg, dag) = load_project(project.path()).unwrap();
    let json = pqflow::internals::catalog::to_json(
        &pqflow::internals::catalog::catalog(project.path(), &cfg, &dag)
            .await
            .unwrap(),
    )
    .unwrap();
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    let settings = |name: &str| {
        json["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["name"] == name)
            .unwrap()["settings"]
            .clone()
    };
    let m = settings("m");
    assert_eq!(m["compression"], "zstd(6)");
    assert_eq!(m["bloom_filter_columns"], serde_json::json!(["id"]));
    assert!(m["statistics"].is_null() && m["max_row_group_size"].is_null());
    assert_eq!(settings("own")["statistics"], "none");
}

/// The metadata of one file, page indexes included.
fn metadata(path: &Path) -> ParquetMetaData {
    ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&File::open(path).unwrap())
        .unwrap()
}

/// Data pages of the column `name` in the file's first row group.
fn pages(path: &Path, name: &str) -> usize {
    let meta = metadata(path);
    let columns = meta.row_group(0).columns();
    let index = columns
        .iter()
        .position(|c| c.column_path().string() == name)
        .unwrap();
    let page_index = meta.page_index_for_row_group(0);
    page_index.page_locations(index).unwrap().len()
}

/// Whether column `name` uses `encoding`, and whether it has a dictionary.
fn encoded(path: &Path, name: &str, encoding: Encoding) -> (bool, bool) {
    let meta = metadata(path);
    let columns = meta.row_group(0).columns();
    let column = columns
        .iter()
        .find(|c| c.column_path().string() == name)
        .unwrap();
    let used = column.encodings().any(|e| e == encoding);
    (used, column.dictionary_page_offset().is_some())
}

const LAYOUT: &str = "-- pqflow: max_page_rows=10\n-- pqflow: writer_version=2.0\n\
                      -- pqflow: encodings={ id = \"delta_binary_packed\" }\n";

fn assert_layout(path: &Path) {
    assert!(pages(path, "id") > 1, "{}", path.display());
    let delta = Encoding::DELTA_BINARY_PACKED;
    assert_eq!(encoded(path, "id", delta), (true, false));
    assert!(encoded(path, "ts", delta).1, "ts keeps its dictionary");
    assert_eq!(metadata(path).file_metadata().version(), 2);
}

#[tokio::test]
async fn page_rows_encodings_and_version_apply_to_a_whole_output() {
    let models = [("plain", SELECT), ("m", &format!("{LAYOUT}{SELECT}"))];
    let project = project("", &models, &rows(3000)).await;
    run(&project).await.unwrap();
    assert_layout(&out(&project, "m.parquet"));

    let plain = out(&project, "plain.parquet");
    assert_eq!(pages(&plain, "id"), 1);
    assert_eq!(
        encoded(&plain, "id", Encoding::DELTA_BINARY_PACKED),
        (false, true)
    );
    assert_eq!(metadata(&plain).file_metadata().version(), 1);
}

#[tokio::test]
async fn page_rows_encodings_and_version_apply_to_partitioned_and_compacted_files() {
    let header = "-- pqflow: partition_by=country\n-- pqflow: materialized=incremental\n\
                  -- pqflow: updated_at=id\n";
    let project = project(
        "",
        &[("m", &format!("{LAYOUT}{header}{SELECT}"))],
        &rows(3000),
    )
    .await;
    run(&project).await.unwrap();
    write_src(&project, &rows(6000)).await;
    run(&project).await.unwrap();
    let dir = out(&project, "m");
    let found = files(&dir);
    assert_eq!(found.len(), 4);
    found.iter().for_each(|f| assert_layout(f));

    let (cfg, dag) = load_project(project.path()).unwrap();
    compact(project.path(), &cfg, &dag, None, &Events::default())
        .await
        .unwrap();
    let found = files(&dir);
    assert_eq!(found.len(), 2);
    found.iter().for_each(|f| assert_layout(f));
}

#[tokio::test]
async fn top_level_page_rows_and_version_apply_unless_the_model_sets_its_own() {
    let own =
        format!("-- pqflow: max_page_rows=100000\n-- pqflow: writer_version=\"1.0\"\n{SELECT}");
    let top = "max_page_rows = 10\nwriter_version = \"2.0\"";
    let project = project(top, &[("inherits", SELECT), ("own", &own)], &rows(3000)).await;
    run(&project).await.unwrap();
    let inherits = out(&project, "inherits.parquet");
    assert!(pages(&inherits, "id") > 1);
    assert_eq!(metadata(&inherits).file_metadata().version(), 2);
    let own = out(&project, "own.parquet");
    assert_eq!(pages(&own, "id"), 1);
    assert_eq!(metadata(&own).file_metadata().version(), 1);
}

#[tokio::test]
async fn a_column_can_have_a_bloom_filter_and_an_encoding() {
    let config = "[models.m]\nbloom_filter_columns = [\"id\"]\nencodings = { id = \"plain\" }\n";
    let project = project("", &[("m", SELECT)], &rows(10)).await;
    let toml = std::fs::read_to_string(project.path().join("pqflow.toml")).unwrap();
    project.write("pqflow.toml", &format!("{toml}{config}"));
    run(&project).await.unwrap();
    let file = out(&project, "m.parquet");
    assert_eq!(footer(&file).bloom, [["id"]]);
    assert_eq!(encoded(&file, "id", Encoding::PLAIN), (true, false));
}

#[tokio::test]
async fn bad_layout_values_fail_at_load_naming_the_model() {
    for (setting, expected) in [
        (
            "max_page_rows = 0",
            "max_page_rows must be a positive whole number, got 0",
        ),
        ("max_page_rows = \"x\"", "got \"x\""),
        (
            "writer_version = \"3.0\"",
            "must be \"1.0\" or \"2.0\", got 3.0",
        ),
        ("writer_version = 2", "got 2"),
        ("encodings = {}", "sets encodings with no columns"),
        ("encodings = { id = \"zip\" }", "unknown encoding 'zip'"),
        ("encodings = { id = \"alp\" }", "still in preview"),
        (
            "encodings = { id = 1 }",
            "encoding for 'id' must be a string",
        ),
    ] {
        let project = project("", &[("m", SELECT)], &rows(1)).await;
        let toml = std::fs::read_to_string(project.path().join("pqflow.toml")).unwrap();
        project.write("pqflow.toml", &format!("{toml}[models.m]\n{setting}\n"));
        let err = load_error(&project);
        assert!(
            err.contains("model 'm'") && err.contains(expected),
            "{setting}: {err}"
        );
    }
}

#[tokio::test]
async fn bad_top_level_layout_values_name_pqflow_toml() {
    for top in [
        "max_page_rows = 0",
        "writer_version = \"3.0\"",
        "encodings = { id = \"plain\" }",
    ] {
        let project = project(top, &[("m", SELECT)], &rows(1)).await;
        let err = load_error(&project);
        assert!(err.contains("pqflow.toml"), "{top}: {err}");
    }
}

#[tokio::test]
async fn a_view_cannot_set_a_layout_option() {
    for setting in [
        "max_page_rows=5",
        "writer_version=2.0",
        "encodings={ id = \"plain\" }",
    ] {
        let sql = format!("-- pqflow: materialized=view\n-- pqflow: {setting}\n{SELECT}");
        let project = project("", &[("v", &sql)], &rows(1)).await;
        let err = load_error(&project);
        assert!(err.contains("model 'v' is a view"), "{setting}: {err}");
    }
}

#[tokio::test]
async fn an_encoding_a_column_cannot_take_fails_before_anything_is_written() {
    let select = "SELECT id, country, id > 1 AS big, make_array(id) AS ids, ts FROM src";
    for (encodings, partition, expected) in [
        ("nope = \"plain\"", "", "which is not one of its columns"),
        (
            "country = \"plain\"",
            "country",
            "which is a partition_by column",
        ),
        ("ids = \"plain\"", "", "which is a nested column"),
        (
            "country = \"delta_binary_packed\"",
            "",
            "a BYTE_ARRAY column",
        ),
        ("big = \"byte_stream_split\"", "", "a BOOLEAN column"),
        ("big = \"dictionary\"", "", "a BOOLEAN column"),
        ("id = \"delta_byte_array\"", "", "a INT64 column"),
    ] {
        let mut sql = format!("-- pqflow: encodings={{ {encodings} }}\n{select}");
        if !partition.is_empty() {
            sql = format!("-- pqflow: partition_by={partition}\n{sql}");
        }
        let project = project("", &[("m", &sql)], &rows(3)).await;
        let err = format!("{:#}", run(&project).await.unwrap_err());
        assert!(
            err.contains("model 'm'") && err.contains(expected),
            "{encodings}: {err}"
        );
        for path in ["m", "m.parquet", ".m.staging"] {
            assert!(!out(&project, path).exists(), "{encodings}: {path}");
        }
    }
}

#[tokio::test]
async fn every_encoding_writes_a_column_it_supports() {
    let select = "SELECT id, country, CAST(id AS DOUBLE) AS price FROM src";
    for (column, name, encoding) in [
        ("id", "plain", Encoding::PLAIN),
        ("id", "dictionary", Encoding::RLE_DICTIONARY),
        ("id", "delta_binary_packed", Encoding::DELTA_BINARY_PACKED),
        (
            "country",
            "delta_length_byte_array",
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
        ),
        ("country", "delta_byte_array", Encoding::DELTA_BYTE_ARRAY),
        ("price", "byte_stream_split", Encoding::BYTE_STREAM_SPLIT),
    ] {
        let sql = format!("-- pqflow: encodings={{ {column} = \"{name}\" }}\n{select}");
        let project = project("", &[("m", &sql)], &rows(20)).await;
        run(&project).await.unwrap();
        let file = out(&project, "m.parquet");
        assert_eq!(
            encoded(&file, column, encoding),
            (true, name == "dictionary"),
            "{name}"
        );
    }
}

#[tokio::test]
async fn the_catalog_shows_layout_options() {
    let models = [("m", &*format!("{LAYOUT}{SELECT}")), ("plain", SELECT)];
    let project = project("", &models, &rows(1)).await;
    let (cfg, dag) = load_project(project.path()).unwrap();
    let text = to_json(&catalog(project.path(), &cfg, &dag).await.unwrap()).unwrap();
    let doc: serde_json::Value = serde_json::from_str(&text).unwrap();
    let settings = &doc["models"][0]["settings"];
    assert_eq!(settings["max_page_rows"], 10);
    assert_eq!(settings["writer_version"], "2.0");
    assert_eq!(
        settings["encodings"],
        serde_json::json!({"id": "delta_binary_packed"})
    );
    let plain = &doc["models"][1]["settings"];
    for key in ["max_page_rows", "writer_version", "encodings"] {
        assert!(plain[key].is_null(), "{key}");
    }
}
