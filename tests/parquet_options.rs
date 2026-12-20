mod common;

use common::TempProject;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::prelude::*;
use pqflow::compact::compact;
use pqflow::load_project;
use pqflow::runner::{self, RunOptions};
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

async fn run(project: &TempProject) -> anyhow::Result<Vec<pqflow::report::ModelStats>> {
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
    compact(project.path(), &cfg, &dag, None).await.unwrap();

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
        compact(project.path(), &cfg, &dag, None).await.unwrap_err()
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
    let json = pqflow::catalog::to_json(
        &pqflow::catalog::catalog(project.path(), &cfg, &dag)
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
