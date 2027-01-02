//! An incremental model with a `unique_key` and without `updated_at`: a run finds what changed by
//! comparing its rows with the output. And `keep_history` with a list of columns.

use crate::common::TempProject;
use std::process::Command;

const CONFIG: &str = "output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n";
const MODEL: &str = "-- pqflow: materialized=incremental\n-- pqflow: unique_key=id\n";
const SELECT: &str = "SELECT id, n FROM t";
const HISTORY: &str = "-- pqflow: keep_history=true\n";

fn project(settings: &str, select: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir(p.path().join("data")).unwrap();
    p.write("pqflow.toml", CONFIG);
    p.write("models/m.sql", &format!("{MODEL}{settings}{select}"));
    p
}

fn cli(p: &TempProject, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .arg("-p")
        .arg(p.path())
        .args(args)
        .output()
        .unwrap();
    let text = [out.stdout, out.stderr].concat();
    (out.status.success(), String::from_utf8(text).unwrap())
}

fn ok(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(ok, "{args:?}: {text}");
    text
}

fn fails(p: &TempProject, args: &[&str]) -> String {
    let (ok, text) = cli(p, args);
    assert!(!ok, "{args:?}: {text}");
    text
}

/// A run with these rows in the source.
fn run(p: &TempProject, rows: &str) -> String {
    p.write("data/t.csv", rows);
    ok(p, &["run"])
}

fn query(p: &TempProject, sql: &str) -> Vec<String> {
    let text = ok(p, &["query", sql]);
    let rows = text.lines().filter(|l| l.starts_with('|')).skip(1);
    rows.map(|row| {
        let cells = row.trim_matches('|').split('|').map(str::trim);
        cells.collect::<Vec<_>>().join(",")
    })
    .collect()
}

/// Each row with the number of the change that made it: 1 for the first time there is, and so on.
fn changes(p: &TempProject) -> Vec<String> {
    query(
        p,
        "SELECT id, n, dense_rank() OVER (ORDER BY changed_at) AS change FROM m ORDER BY id, change",
    )
}

/// Each version with the numbers of its start and its end.
fn versions(p: &TempProject) -> Vec<String> {
    query(
        p,
        "WITH times AS (SELECT at, row_number() OVER (ORDER BY at) AS number FROM \
         (SELECT valid_from AS at FROM m UNION SELECT valid_to FROM m WHERE valid_to IS NOT NULL) a) \
         SELECT id, n, f.number AS a, coalesce(t.number, 0) AS b \
         FROM m JOIN times f ON f.at = valid_from LEFT JOIN times t ON t.at = valid_to ORDER BY id, a",
    )
}

#[test]
fn only_a_row_that_differs_gets_a_new_time() {
    let p = project("", SELECT);
    run(&p, "id,n\n1,10\n2,20\n3,\n");
    assert_eq!(changes(&p), ["1,10,1", "2,20,1", "3,,1"]);
    run(&p, "id,n\n1,10\n2,21\n3,\n4,40\n");
    assert_eq!(changes(&p), ["1,10,1", "2,21,2", "3,,1", "4,40,2"]);
    // A NULL that gets a value, and the other way round.
    run(&p, "id,n\n1,\n2,21\n3,30\n4,40\n");
    assert_eq!(changes(&p), ["1,,2", "2,21,1", "3,30,2", "4,40,1"]);
    // A row that isn't in the SELECT any more stays, as with an updated_at.
    run(&p, "id,n\n2,21\n");
    assert_eq!(changes(&p).len(), 4);
}

#[test]
fn deleted_rows_go() {
    let p = project("-- pqflow: delete_missing=true\n", SELECT);
    run(&p, "id,n\n1,10\n2,20\n");
    run(&p, "id,n\n2,20\n");
    assert_eq!(changes(&p), ["2,20,1"]);
    let p = project("-- pqflow: delete_when=\"n = 0\"\n", SELECT);
    run(&p, "id,n\n1,10\n2,20\n");
    run(&p, "id,n\n1,0\n2,20\n");
    assert_eq!(changes(&p), ["2,20,1"]);
    // A new condition counts for the rows that are as they were.
    let sql = format!("{MODEL}-- pqflow: delete_when=\"n = 20\"\n{SELECT}");
    p.write("models/m.sql", &sql);
    run(&p, "id,n\n2,20\n3,30\n");
    assert_eq!(changes(&p), ["3,30,1"]);
}

#[test]
fn a_time_of_the_run_is_no_difference() {
    for select in [
        "SELECT id, n, now() AS at FROM t",
        "SELECT * FROM (SELECT id, n, now() AS at FROM t) s WHERE id > 0",
        "WITH s AS (SELECT id, n, current_date AS d, random() AS r FROM t) \
         SELECT id, n, d, CAST(r AS VARCHAR) AS at FROM s ORDER BY id",
        "SELECT id, max(n) AS n, now() AS at FROM t GROUP BY id",
    ] {
        let p = project("", select);
        run(&p, "id,n\n1,10\n2,20\n");
        let before = query(&p, "SELECT at FROM m WHERE id = 1");
        run(&p, "id,n\n1,10\n2,21\n");
        assert_eq!(changes(&p), ["1,10,1", "2,21,2"], "{select}");
        assert_eq!(query(&p, "SELECT at FROM m WHERE id = 1"), before);
    }
}

#[test]
fn a_value_made_with_the_time_is_one() {
    // It differs between two runs, and is about the row.
    let select = "SELECT id, n, now() > CAST(t.until AS TIMESTAMP) AS is_over FROM t";
    let p = project("", select);
    run(&p, "id,n,until\n1,10,2999-01-01T00:00:00\n");
    run(&p, "id,n,until\n1,10,2001-01-01T00:00:00\n");
    assert_eq!(query(&p, "SELECT is_over FROM m"), ["true"]);
}

#[test]
fn a_history_has_a_version_for_each_change() {
    let p = project(HISTORY, SELECT);
    run(&p, "id,n\n1,10\n2,20\n");
    run(&p, "id,n\n1,11\n2,20\n");
    run(&p, "id,n\n1,11\n2,20\n3,30\n");
    // Back to what it was: a third version, which is no copy of the first.
    run(&p, "id,n\n1,10\n2,20\n3,30\n");
    let expected = ["1,10,1,2", "1,11,2,4", "1,10,4,0", "2,20,1,0", "3,30,3,0"];
    assert_eq!(versions(&p), expected);
    // Reading everything again changes nothing, as the source has no older version.
    ok(&p, &["run", "--full-refresh"]);
    assert_eq!(versions(&p), expected);
}

#[test]
fn a_row_that_is_back_starts_again() {
    let p = project(
        "-- pqflow: keep_history=true\n-- pqflow: delete_missing=true\n",
        SELECT,
    );
    run(&p, "id,n\n1,10\n2,20\n");
    std::thread::sleep(std::time::Duration::from_secs(1));
    run(&p, "id,n\n2,20\n");
    run(&p, "id,n\n1,10\n2,20\n");
    let found = query(
        &p,
        "SELECT id, count(*), count(valid_to) FROM m GROUP BY id ORDER BY id",
    );
    assert_eq!(found, ["1,2,1", "2,1,0"]);
}

#[test]
fn bad_rows_keep_the_last_good_one_and_are_there_once() {
    for (history, rows) in [
        ("", vec!["1,10,1", "2,20,1"]),
        (HISTORY, vec!["1,10,1", "2,20,1"]),
    ] {
        let p = project(history, SELECT);
        let check = "[tests.m]\nn = [{ check = \"not_null\", severity = \"quarantine\" }]\n";
        p.write("pqflow.toml", &format!("{CONFIG}{check}"));
        run(&p, "id,n\n1,10\n2,20\n");
        for more in ["", "3,\n", "3,\n\n"] {
            run(&p, &format!("id,n\n1,\n2,20\n{more}"));
        }
        assert_eq!(changes(&p), rows, "{history}");
        let bad = query(&p, "SELECT id FROM quarantine.m ORDER BY id");
        assert_eq!(bad, ["1", "3"], "{history}");
        run(&p, "id,n\n1,11\n2,20\n3,30\n");
        let now = query(&p, "SELECT n FROM m WHERE id = 1 ORDER BY changed_at DESC");
        assert_eq!(now[0], "11");
    }
}

#[test]
fn a_row_that_is_good_again_leaves_quarantine() {
    let p = project("-- pqflow: max_quarantined=1\n", SELECT);
    let check = "[tests.m]\nn = [{ check = \"not_null\", severity = \"quarantine\" }]\n";
    p.write("pqflow.toml", &format!("{CONFIG}{check}"));
    run(&p, "id,n\n1,10\n2,20\n3,30\n");
    run(&p, "id,n\n1,\n2,20\n3,30\n");
    // It is the second of two, and the first isn't counted again.
    run(&p, "id,n\n1,\n2,\n3,30\n");
    assert_eq!(
        query(&p, "SELECT id FROM quarantine.m ORDER BY id"),
        ["1", "2"]
    );
    run(&p, "id,n\n1,10\n2,\n3,30\n");
    assert_eq!(query(&p, "SELECT id FROM quarantine.m"), ["2"]);
    assert_eq!(changes(&p), ["1,10,1", "2,20,1", "3,30,1"]);
}

#[test]
fn a_model_that_reads_it_gets_the_changes() {
    let p = project("", SELECT);
    p.write(
        "models/log.sql",
        "-- pqflow: materialized=incremental\n-- pqflow: updated_at=changed_at\n\
         SELECT id, n, changed_at FROM m",
    );
    run(&p, "id,n\n1,10\n2,20\n");
    run(&p, "id,n\n1,10\n2,21\n");
    run(&p, "id,n\n1,12\n2,21\n");
    let log = query(&p, "SELECT id, n FROM log ORDER BY changed_at, id");
    assert_eq!(log, ["1,10", "2,20", "2,21", "1,12"]);
}

#[test]
fn two_rows_of_a_key_are_an_error() {
    for history in ["", HISTORY] {
        let p = project(history, SELECT);
        p.write("data/t.csv", "id,n\n1,10\n1,11\n");
        let text = fails(&p, &["run"]);
        assert!(
            text.contains("without an updated_at nothing says which one is right"),
            "{text}"
        );
    }
}

#[test]
fn says_what_does_not_fit() {
    for (settings, select, wanted) in [
        ("-- pqflow: late=\"2 days\"\n", SELECT, "which late needs"),
        (
            "-- pqflow: erase_when=\"n = 1\"\n",
            SELECT,
            "which erase_when needs",
        ),
        (
            "",
            "SELECT id, n, 1 AS changed_at FROM t",
            "a column named 'changed_at', which pqflow adds",
        ),
        (
            "-- pqflow: keep_history=[\"x\"]\n",
            SELECT,
            "keeps the history of 'x', which is not one of its columns",
        ),
        ("-- pqflow: keep_history=[]\n", SELECT, "to no column"),
        (
            "-- pqflow: keep_history=often\n",
            SELECT,
            "keep_history must be true, false or a list of columns",
        ),
    ] {
        let p = project(settings, select);
        p.write("data/t.csv", "id,n\n1,10\n");
        let text = fails(&p, &["run"]);
        assert!(text.contains(wanted), "{settings}{select}: {text}");
    }
}

#[test]
fn a_model_can_change_from_updated_at_to_none() {
    let p = project("-- pqflow: updated_at=at\n", "SELECT id, n, at FROM t");
    run(&p, "id,n,at\n1,10,2026-01-01\n");
    p.write("models/m.sql", &format!("{MODEL}{SELECT}"));
    let text = fails(&p, &["run"]);
    assert!(text.contains("--full-refresh"), "{text}");
    ok(&p, &["run", "--full-refresh"]);
    assert_eq!(changes(&p), ["1,10,1"]);
}

const CITY: &str = "-- pqflow: updated_at=at\n-- pqflow: keep_history=[\"city\"]\n";
const PEOPLE: &str = "SELECT id, city, phone, CAST(at AS DATE) AS at FROM t";

fn people(p: &TempProject) -> Vec<String> {
    query(
        p,
        "SELECT city, phone, at, valid_from, valid_to FROM m ORDER BY id, valid_from",
    )
}

#[test]
fn only_the_listed_columns_make_a_version() {
    let p = project(CITY, PEOPLE);
    run(&p, "id,city,phone,at\n1,Berlin,111,2026-01-01\n");
    run(&p, "id,city,phone,at\n1,Berlin,222,2026-02-01\n");
    let berlin = ["Berlin,222,2026-01-01,2026-01-01,"];
    assert_eq!(people(&p), berlin);
    run(&p, "id,city,phone,at\n1,Hamburg,333,2026-03-01\n");
    run(&p, "id,city,phone,at\n1,Hamburg,444,2026-04-01\n");
    let expected = [
        "Berlin,444,2026-01-01,2026-01-01,2026-03-01",
        "Hamburg,444,2026-03-01,2026-03-01,",
    ];
    assert_eq!(people(&p), expected);
    ok(&p, &["run", "--full-refresh"]);
    assert_eq!(people(&p), expected);
}

#[test]
fn several_rows_of_a_key_become_their_versions_at_once() {
    let p = project(CITY, PEOPLE);
    run(
        &p,
        "id,city,phone,at\n1,Berlin,1,2026-01-01\n1,Berlin,2,2026-02-01\n1,,3,2026-03-01\n\
         1,,4,2026-04-01\n1,Berlin,5,2026-05-01\n",
    );
    assert_eq!(
        people(&p),
        [
            "Berlin,5,2026-01-01,2026-01-01,2026-03-01",
            ",5,2026-03-01,2026-03-01,2026-05-01",
            "Berlin,5,2026-05-01,2026-05-01,"
        ]
    );
}

#[test]
fn a_time_without_the_row_is_no_part_of_a_version() {
    let when = "-- pqflow: delete_when=\"phone = 0\"\n";
    let p = project(&format!("{CITY}{when}"), PEOPLE);
    run(&p, "id,city,phone,at\n1,Berlin,1,2026-01-01\n");
    run(&p, "id,city,phone,at\n1,Berlin,0,2026-02-01\n");
    run(&p, "id,city,phone,at\n1,Berlin,2,2026-03-01\n");
    assert_eq!(
        people(&p),
        [
            "Berlin,2,2026-01-01,2026-01-01,2026-02-01",
            "Berlin,2,2026-03-01,2026-03-01,"
        ]
    );
}

#[test]
fn a_history_of_columns_works_without_updated_at() {
    let p = project(
        "-- pqflow: keep_history=[\"n\"]\n",
        "SELECT id, n, phone FROM t",
    );
    run(&p, "id,n,phone\n1,10,1\n2,20,1\n");
    run(&p, "id,n,phone\n1,10,2\n2,21,1\n");
    run(&p, "id,n,phone\n1,10,3\n2,21,1\n");
    let found = query(
        &p,
        "SELECT id, n, phone, valid_to IS NULL AS is_current FROM m ORDER BY id, valid_from",
    );
    assert_eq!(found, ["1,10,3,true", "2,20,1,false", "2,21,1,true"]);
}

/// A destination gets what changed, and not what a run has only read again.
#[cfg(feature = "sqlite")]
#[test]
fn only_the_changes_are_published() {
    let p = project("", SELECT);
    let publish = "publish = { type = \"sqlite\", connection = \"b.db\", table = \"m\" }";
    p.write("pqflow.toml", &format!("{CONFIG}[models.m]\n{publish}\n"));
    run(&p, "id,n\n1,10\n2,20\n");
    let text = run(&p, "id,n\n1,10\n2,21\n");
    assert!(text.contains("updated 1 rows in m"), "{text}");
    let text = run(&p, "id,n\n1,12\n2,21\n");
    assert!(text.contains("updated 1 rows in m"), "{text}");
}
