//! `publish = { type = "google_sheet" }`: its settings in every build, and with the feature the
//! writing, against a fake of the Sheets API that has the tabs of one spreadsheet.

use crate::common::TempProject;
use pqflow::Project;

/// A project with a CSV source `t` and the model `m`.
fn project(config: &str) -> TempProject {
    let p = TempProject::new();
    std::fs::create_dir_all(p.path().join("data")).unwrap();
    p.write("data/t.csv", "id,n\n1,10\n2,20\n");
    p.write("models/m.sql", "SELECT id, n FROM t ORDER BY id");
    configure(&p, config);
    p
}

fn configure(p: &TempProject, config: &str) {
    p.write(
        "pqflow.toml",
        &format!("output_dir = \"out\"\n[sources]\nt = \"data/t.csv\"\n{config}"),
    );
}

fn load_error(config: &str) -> String {
    let p = project(config);
    p.write("models/n.sql", "SELECT 1 AS one");
    format!("{:#}", Project::load(p.path()).map(drop).unwrap_err())
}

const URL: &str = "https://docs.google.com/spreadsheets/d/ID123/edit#gid=0";

#[test]
fn bad_settings_are_load_errors_that_name_the_model() {
    let long = format!("url = \"{URL}\", sheet = \"{}\"", "x".repeat(101));
    for (settings, wants) in [
        ("sheet = \"Report\"".to_string(), "needs a url"),
        (format!("url = \"{URL}\""), "needs a sheet"),
        (format!("url = \"{URL}\", sheet = \"\""), "sheet is empty"),
        (format!("url = \"{URL}\", sheet = 5"), "must be a tab title"),
        (long, "longer than the 100 characters"),
        (
            "url = \"https://example.com/x\", sheet = \"Report\"".to_string(),
            "url must start with",
        ),
        (
            format!("url = \"{URL}\", sheet = \"Report\", table = \"x\""),
            "does not apply",
        ),
    ] {
        let publish = format!("[models.m]\npublish = {{ type = \"google_sheet\", {settings} }}\n");
        let e = load_error(&publish);
        assert!(
            e.contains("model 'm': publish: ") && e.contains(wants),
            "{settings}: {e}"
        );
    }
}

#[test]
fn a_tab_belongs_to_one_model_and_no_source() {
    let publish = |model: &str, title: &str| {
        format!(
            "[models.{model}]\npublish = {{ type = \"google_sheet\", url = \"{URL}\", \
             sheet = \"{title}\" }}\n"
        )
    };
    let e = load_error(&(publish("m", "Report") + &publish("n", "REPORT")));
    assert!(e.contains("models 'm' and 'n' both publish"), "{e}");

    let source = "s = { type = \"google_sheet\", url = \
                  \"https://docs.google.com/spreadsheets/d/ID123/edit\", sheet = \"Report\" }\n";
    let e = load_error(&format!("{source}{}", publish("m", "Report")));
    assert!(e.contains("which is source 's'"), "{e}");

    let p = project(&format!("{source}{}", publish("m", "Another")));
    Project::load(p.path()).unwrap();
}

#[cfg(not(feature = "google-sheets"))]
#[tokio::test]
async fn without_the_feature_a_run_fails_before_it_builds() {
    let p = project(&format!(
        "[models.m]\npublish = {{ type = \"google_sheet\", url = \"{URL}\", sheet = \"R\" }}\n"
    ));
    let project = Project::load(p.path()).unwrap();
    let run = project.run(&pqflow::RunOptions::default()).await;
    let e = format!("{:#}", anyhow::Error::from(run.unwrap_err()));
    assert!(e.contains("--features google-sheets"), "{e}");
    assert!(!p.path().join("out/m.parquet").exists());
}

#[cfg(feature = "google-sheets")]
mod with_the_feature {
    use super::*;
    use pqflow::internals::google_sheets::{use_api, Api};
    use pqflow::RunOptions;
    use serde_json::{json, Value};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    const TOKEN: &str = "fake-token-hunter2";

    #[derive(Clone)]
    struct Tab {
        id: u64,
        title: String,
        hidden: bool,
        frozen: u64,
        /// As many rows and columns as the grid has; null for an empty cell.
        cells: Vec<Vec<Value>>,
        marks: Vec<(String, String)>,
    }

    impl Tab {
        fn new(id: u64, title: &str, cells: Vec<Vec<Value>>) -> Self {
            Self {
                id,
                title: title.to_string(),
                hidden: false,
                frozen: 0,
                cells,
                marks: Vec::new(),
            }
        }

        fn columns(&self) -> usize {
            self.cells.first().map_or(0, Vec::len)
        }

        fn resize(&mut self, grid: &Value) {
            let (rows, columns) = (number(&grid["rowCount"]), number(&grid["columnCount"]));
            for row in &mut self.cells {
                row.resize(columns, Value::Null);
            }
            self.cells.resize(rows, vec![Value::Null; columns]);
        }
    }

    fn number(value: &Value) -> usize {
        usize::try_from(value.as_u64().unwrap()).unwrap()
    }

    #[derive(Default)]
    struct State {
        tabs: Vec<Tab>,
        /// The method, path and body of every request.
        requests: Vec<(String, String)>,
        /// The status to answer the request with this number with, in place of doing it.
        failures: Vec<(usize, u16)>,
    }

    /// One spreadsheet on 127.0.0.1.
    struct Fake {
        id: String,
        state: Arc<Mutex<State>>,
    }

    impl Fake {
        /// Each test has its own `id`, by which `use_api` finds the fake.
        fn start(id: &str, tabs: Vec<Tab>) -> Self {
            let state = Arc::new(Mutex::new(State {
                tabs,
                ..State::default()
            }));
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let (shared, prefix) = (state.clone(), format!("/v4/spreadsheets/{id}"));
            std::thread::spawn(move || {
                for stream in listener.incoming().flatten() {
                    answer(stream, &prefix, &shared);
                }
            });
            use_api(
                id,
                Api {
                    base,
                    token: TOKEN.to_string(),
                    retry_delay: Duration::from_millis(1),
                },
            );
            Self {
                id: id.to_string(),
                state,
            }
        }

        fn publish(&self, title: &str) -> String {
            format!(
                "[models.m]\npublish = {{ type = \"google_sheet\", url = \
                 \"https://docs.google.com/spreadsheets/d/{}/edit\", sheet = \"{title}\" }}\n",
                self.id
            )
        }

        fn titles(&self) -> Vec<String> {
            let state = self.state.lock().unwrap();
            state.tabs.iter().map(|t| t.title.clone()).collect()
        }

        fn tab(&self, title: &str) -> Tab {
            let state = self.state.lock().unwrap();
            let tab = state.tabs.iter().find(|t| t.title == title);
            tab.unwrap_or_else(|| panic!("no tab {title}")).clone()
        }

        fn cells(&self, title: &str) -> Value {
            json!(self.tab(title).cells)
        }

        /// The requests since the last call: `GET`, `PUT` or `POST`, and the path.
        fn take(&self) -> Vec<(String, String)> {
            std::mem::take(&mut self.state.lock().unwrap().requests)
        }

        /// Fail the request with this number, counted from 0 and from the last `take`.
        fn fail(&self, request: usize, status: u16) {
            self.state.lock().unwrap().failures.push((request, status));
        }
    }

    fn answer(mut stream: TcpStream, prefix: &str, state: &Mutex<State>) {
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let (mut length, mut token) = (0, false);
        loop {
            let mut header = String::new();
            reader.read_line(&mut header).unwrap();
            let Some((name, value)) = header.trim().split_once(':') else {
                break;
            };
            match name.to_ascii_lowercase().as_str() {
                "content-length" => length = value.trim().parse().unwrap(),
                "authorization" => token = value.trim() == format!("Bearer {TOKEN}"),
                _ => {}
            }
        }
        assert!(token, "a request without the token");
        assert!(length <= 2_100_000, "{length} bytes in one request");
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        let mut parts = line.split(' ');
        let (method, path) = (parts.next().unwrap(), parts.next().unwrap());
        let path = path.strip_prefix(prefix).unwrap();

        let mut state = state.lock().unwrap();
        let number = state.requests.len();
        state.requests.push((method.to_string(), path.to_string()));
        let failure = state.failures.iter().position(|(at, _)| *at == number);
        let (status, reply) = match failure {
            Some(at) => (state.failures.remove(at).1, json!({"error": "hunter2"})),
            None => {
                let mut tabs = state.tabs.clone();
                match apply(&mut tabs, method, path, &body) {
                    // All of a request's changes, or none.
                    Ok(reply) => {
                        state.tabs = tabs;
                        (200, reply)
                    }
                    Err(e) => (400, json!({ "error": e })),
                }
            }
        };
        let reply = reply.to_string();
        let _ = write!(
            stream,
            "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{reply}",
            reply.len()
        );
    }

    fn apply(tabs: &mut Vec<Tab>, method: &str, path: &str, body: &[u8]) -> Result<Value, String> {
        let body: Value = serde_json::from_slice(body).unwrap_or_default();
        match method {
            "GET" if path.starts_with("?fields=") => Ok(json!({ "sheets": listed(tabs) })),
            "GET" => {
                let range = path.strip_prefix("/values/").unwrap();
                let title = range.split('?').next().unwrap();
                let tab = tabs.iter().find(|t| t.title == title);
                Ok(json!({ "values": tab.ok_or("no such tab")?.cells }))
            }
            "PUT" => put_values(tabs, path, &body).map(|()| json!({})),
            _ => {
                assert_eq!(path, ":batchUpdate");
                for request in body["requests"].as_array().unwrap() {
                    let (kind, request) = request.as_object().unwrap().iter().next().unwrap();
                    update(tabs, kind, request)?;
                    let cells: usize = tabs.iter().map(|t| t.cells.len() * t.columns()).sum();
                    assert!(cells <= 10_000_000, "{cells} cells");
                }
                Ok(json!({}))
            }
        }
    }

    fn listed(tabs: &[Tab]) -> Vec<Value> {
        tabs.iter()
            .map(|t| {
                let marks = t.marks.iter();
                let marks = marks.map(|(k, v)| json!({"metadataKey": k, "metadataValue": v}));
                json!({
                    "properties": { "sheetId": t.id, "title": t.title, "gridProperties": {
                        "rowCount": t.cells.len(),
                        "columnCount": t.columns(),
                        "frozenRowCount": t.frozen,
                    } },
                    "developerMetadata": marks.collect::<Vec<_>>(),
                })
            })
            .collect()
    }

    /// `<title>!A<row>:<letters><row>`, exactly as large as the values.
    fn put_values(tabs: &mut [Tab], path: &str, body: &Value) -> Result<(), String> {
        let range = path.strip_prefix("/values/").unwrap();
        let range = range.strip_suffix("?valueInputOption=RAW").unwrap();
        let (title, range) = range.split_once('!').unwrap();
        let (from, to) = range.split_once(':').unwrap();
        let from: usize = from.strip_prefix('A').unwrap().parse().unwrap();
        let to = to.trim_start_matches(|c: char| c.is_ascii_uppercase());
        let rows = body["values"].as_array().unwrap();
        assert_eq!(rows.len(), to.parse::<usize>().unwrap() + 1 - from);
        let tab = tabs.iter_mut().find(|t| t.title == title);
        let tab = tab.ok_or("no such tab")?;
        for (i, row) in rows.iter().enumerate() {
            let cells = tab.cells.get_mut(from - 1 + i).ok_or("outside the grid")?;
            let row = row.as_array().unwrap();
            assert_eq!(row.len(), cells.len());
            cells.clone_from(row);
        }
        Ok(())
    }

    fn update(tabs: &mut Vec<Tab>, kind: &str, request: &Value) -> Result<(), String> {
        let at = |tabs: &[Tab], id: &Value| {
            let at = tabs.iter().position(|t| json!(t.id) == *id);
            at.ok_or("no such tab".to_string())
        };
        match kind {
            "addSheet" => {
                let p = &request["properties"];
                let title = p["title"].as_str().unwrap();
                let taken = |t: &Tab| {
                    json!(t.id) == p["sheetId"] || t.title.to_lowercase() == title.to_lowercase()
                };
                if tabs.iter().any(taken) {
                    return Err("the tab is there".into());
                }
                let mut tab = Tab::new(p["sheetId"].as_u64().unwrap(), title, vec![vec![]]);
                tab.hidden = p["hidden"] == json!(true);
                tab.resize(&p["gridProperties"]);
                tabs.push(tab);
            }
            "createDeveloperMetadata" => {
                let metadata = &request["developerMetadata"];
                assert_eq!(metadata["visibility"], "DOCUMENT");
                let at = at(tabs, &metadata["location"]["sheetId"])?;
                let text = |key: &str| metadata[key].as_str().unwrap().to_string();
                tabs[at]
                    .marks
                    .push((text("metadataKey"), text("metadataValue")));
            }
            "deleteSheet" => {
                let at = at(tabs, &request["sheetId"])?;
                tabs.remove(at);
            }
            "updateSheetProperties" => {
                assert_eq!(
                    request["fields"],
                    "gridProperties.rowCount,gridProperties.columnCount"
                );
                let p = &request["properties"];
                let at = at(tabs, &p["sheetId"])?;
                if p["gridProperties"]["rowCount"].as_u64() <= Some(tabs[at].frozen) {
                    return Err("only frozen rows would be left".into());
                }
                tabs[at].resize(&p["gridProperties"]);
            }
            "updateCells" => {
                assert_eq!(request["fields"], "userEnteredValue");
                let at = at(tabs, &request["range"]["sheetId"])?;
                for cell in tabs[at].cells.iter_mut().flatten() {
                    *cell = Value::Null;
                }
            }
            "copyPaste" => {
                assert_eq!(request["pasteType"], "PASTE_VALUES");
                let (from, to) = (&request["source"], &request["destination"]);
                let source = tabs[at(tabs, &from["sheetId"])?].cells.clone();
                let to = at(tabs, &to["sheetId"])?;
                assert_eq!(number(&from["endRowIndex"]), source.len());
                assert_eq!(number(&from["endColumnIndex"]), source[0].len());
                for (row, cells) in source.into_iter().enumerate() {
                    for (column, cell) in cells.into_iter().enumerate() {
                        tabs[to].cells[row][column] = cell;
                    }
                }
            }
            other => panic!("the fake has no {other}"),
        }
        Ok(())
    }

    async fn run(p: &TempProject) -> Result<(), String> {
        let project = Project::load(p.path()).unwrap();
        let run = project.run(&RunOptions::default()).await;
        run.map(drop).map_err(|e| {
            let e = format!("{:#}", anyhow::Error::from(e));
            assert!(!e.contains("hunter2"), "{e}");
            e
        })
    }

    fn typed() -> Tab {
        Tab::new(0, "Notes", vec![vec![json!("typed by hand")]])
    }

    #[tokio::test]
    async fn makes_a_tab_and_then_replaces_its_rows() {
        let fake = Fake::start("publish-new", vec![typed()]);
        let p = project(&fake.publish("Daily revenue"));
        run(&p).await.unwrap();
        assert_eq!(fake.titles(), ["Notes", "Daily revenue"]);
        let first = fake.tab("Daily revenue");
        assert_eq!(json!(first.cells), json!([["id", "n"], [1, 10], [2, 20]]));
        assert!(!first.hidden);

        // Up to date: nobody is asked.
        fake.take();
        run(&p).await.unwrap();
        assert_eq!(fake.take().len(), 0);

        p.write("data/t.csv", "id,n\n1,10\n2,20\n3,30\n4,40\n");
        run(&p).await.unwrap();
        assert_eq!(
            fake.cells("Daily revenue"),
            json!([["id", "n"], [1, 10], [2, 20], [3, 30], [4, 40]])
        );
        p.write("models/m.sql", "SELECT id FROM t WHERE id = 3");
        run(&p).await.unwrap();
        let last = fake.tab("Daily revenue");
        assert_eq!(json!(last.cells), json!([["id"], [3]]));
        assert_eq!(first.id, last.id);
        assert_eq!(fake.titles(), ["Notes", "Daily revenue"]);
        assert_eq!(fake.cells("Notes"), json!([["typed by hand"]]));
    }

    /// Readers see the old rows until the last request, which has all of the change.
    #[tokio::test]
    async fn a_failure_at_any_request_keeps_the_old_rows_and_leaves_no_tab() {
        let fake = Fake::start("publish-failure", vec![typed()]);
        let p = project(&fake.publish("Report"));
        run(&p).await.unwrap();
        let old = fake.cells("Report");
        p.write("data/t.csv", "id,n\n3,30\n");
        // Read the tabs, make the hidden one, fill it, replace the rows.
        for request in 0..4 {
            fake.take();
            fake.fail(request, 400);
            let e = run(&p).await.unwrap_err();
            assert!(
                e.contains("publishing model 'm' to the table Report") && e.contains("HTTP 400"),
                "{e}"
            );
            assert_eq!(fake.cells("Report"), old, "request {request}");
            assert_eq!(fake.titles(), ["Notes", "Report"], "request {request}");
        }
        run(&p).await.unwrap();
        assert_eq!(fake.cells("Report"), json!([["id", "n"], [3, 30]]));
    }

    #[tokio::test]
    async fn a_hidden_tab_that_was_left_behind_is_deleted() {
        let mut left = Tab::new(5, "pqflow_staging_5", vec![vec![json!(1)]]);
        left.marks = vec![("pqflow_staging".into(), "m".into())];
        let mut other = Tab::new(6, "pqflow_staging_6", vec![vec![json!(1)]]);
        other.marks = vec![("pqflow_staging".into(), "n".into())];
        let fake = Fake::start("publish-left", vec![typed(), left, other]);
        let p = project(&fake.publish("Report"));
        run(&p).await.unwrap();
        assert_eq!(fake.titles(), ["Notes", "pqflow_staging_6", "Report"]);

        // Nor can this one delete its own.
        p.write("data/t.csv", "id,n\n3,30\n");
        fake.take();
        fake.fail(3, 400);
        fake.fail(5, 400);
        let e = run(&p).await.unwrap_err();
        assert!(e.contains("is left behind"), "{e}");
        assert_eq!(fake.titles().len(), 4);
        run(&p).await.unwrap();
        assert_eq!(fake.titles(), ["Notes", "pqflow_staging_6", "Report"]);
    }

    #[tokio::test]
    async fn a_tab_of_somebody_else_is_refused() {
        let mut theirs = Tab::new(7, "Theirs", vec![vec![json!(1)]]);
        theirs.marks = vec![("pqflow_model".into(), "n".into())];
        let fake = Fake::start("publish-refused", vec![typed(), theirs]);
        for (title, wants) in [
            ("Notes", "was not created by pqflow"),
            // Google takes it for the same title.
            ("NOTES", "was not created by pqflow"),
            ("Theirs", "belongs to another model, 'n'"),
        ] {
            fake.take();
            let e = run(&project(&fake.publish(title))).await.unwrap_err();
            assert!(e.contains(wants), "{title}: {e}");
            assert_eq!(fake.take().len(), 1, "{title}");
        }
        assert_eq!(fake.cells("Notes"), json!([["typed by hand"]]));
        assert_eq!(fake.titles(), ["Notes", "Theirs"]);
    }

    #[tokio::test]
    async fn values_are_written_as_they_are() {
        let fake = Fake::start("publish-values", vec![typed()]);
        let p = project(&fake.publish("Values"));
        p.write(
            "models/m.sql",
            "SELECT 9007199254740993 AS large, CAST(1.50 AS DECIMAL(10, 2)) AS amount, \
             0.1 AS ratio, true AS flag, '=SUM(A1)' AS formula, '007' AS code, \
             DATE '2026-01-02' AS day, CAST(NULL AS INT) AS nothing, \
             TIMESTAMP '2026-01-02 03:04:05' AS ts",
        );
        run(&p).await.unwrap();
        assert_eq!(
            fake.cells("Values")[1],
            json!([
                "9007199254740993",
                1.5,
                0.1,
                true,
                "=SUM(A1)",
                "007",
                "2026-01-02",
                null,
                "2026-01-02T03:04:05"
            ])
        );
        p.write("models/m.sql", "SELECT make_array(1) AS list");
        let e = run(&p).await.unwrap_err();
        assert!(e.contains("column 'list'"), "{e}");
    }

    /// Rows without a value at the end of a request would be lost if rows were appended.
    #[tokio::test]
    async fn many_rows_go_in_several_requests() {
        let fake = Fake::start("publish-many", vec![typed()]);
        let p = project(&fake.publish("Many"));
        p.write(
            "models/m.sql",
            "SELECT CASE WHEN value % 2 = 0 THEN value END AS id, \
             CASE WHEN value % 2 = 0 THEN repeat('x', 100) END AS label \
             FROM generate_series(1, 60000) ORDER BY value",
        );
        run(&p).await.unwrap();
        let requests = fake.take();
        let puts = requests.iter().filter(|(method, _)| method == "PUT");
        assert!(puts.count() >= 2, "{requests:?}");
        let cells = fake.tab("Many").cells;
        assert_eq!(cells.len(), 60_001);
        for (i, row) in cells.iter().enumerate().skip(1) {
            let wants = if i % 2 == 0 { json!(i) } else { Value::Null };
            assert_eq!(row[0], wants);
        }
    }

    #[tokio::test]
    async fn an_empty_output_keeps_the_header_below_frozen_rows() {
        let fake = Fake::start("publish-empty", vec![typed()]);
        let p = project(&fake.publish("Empty"));
        run(&p).await.unwrap();
        fake.state.lock().unwrap().tabs[1].frozen = 1;
        p.write("models/m.sql", "SELECT id, n FROM t WHERE id > 5");
        run(&p).await.unwrap();
        assert_eq!(fake.cells("Empty"), json!([["id", "n"], [null, null]]));
    }

    #[tokio::test]
    async fn too_many_cells_change_nothing() {
        let large = Tab::new(3, "Large", vec![vec![Value::Null; 100]; 99_999]);
        let fake = Fake::start("publish-cells", vec![large]);
        let p = project(&fake.publish("Report"));
        p.write(
            "models/m.sql",
            "SELECT value AS id FROM generate_series(1, 60)",
        );
        let e = run(&p).await.unwrap_err();
        assert!(e.contains("10000022 cells"), "{e}");
        assert_eq!(fake.take().len(), 1);
    }

    #[tokio::test]
    async fn a_busy_api_is_asked_again() {
        let fake = Fake::start("publish-busy", vec![typed()]);
        let p = project(&fake.publish("Report"));
        for (request, status) in [(1, 429), (2, 503), (3, 429), (5, 500)] {
            fake.fail(request, status);
        }
        run(&p).await.unwrap();
        assert_eq!(fake.take().len(), 8);
        assert_eq!(fake.titles(), ["Notes", "Report"]);

        p.write("data/t.csv", "id,n\n3,30\n");
        fake.fail(0, 403);
        let e = run(&p).await.unwrap_err();
        assert!(e.contains("as an editor"), "{e}");
    }

    #[tokio::test]
    async fn a_source_reads_the_tab_back() {
        let fake = Fake::start("publish-back", vec![typed()]);
        run(&project(&fake.publish("Report"))).await.unwrap();
        let url = format!("https://docs.google.com/spreadsheets/d/{}/edit", fake.id);
        let p = project(&format!(
            "s = {{ type = \"google_sheet\", url = \"{url}\", sheet = \"Report\" }}\n"
        ));
        p.write("models/m.sql", "SELECT SUM(n) AS id FROM s");
        run(&p).await.unwrap();
        assert_eq!(
            crate::common::ids(&p.path().join("out/m.parquet")).await,
            [30]
        );
    }
}
