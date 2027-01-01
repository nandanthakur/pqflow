//! Events as JSON, one line each: what `pqflow --events` writes.
//!
//! The names here are a promise (docs/running.md), so they are written out and not derived from
//! the fields of `Event`: renaming one there changes nothing here. The `match` has no `_` arm, so
//! a new event without a form here doesn't compile. A field or an event may be added; anything
//! else needs a new `VERSION`. The fields have the order they are put in.

use crate::events::event::Event;
use crate::events::outcomes::{
    Compaction, ModelStats, TestCounts, TestResult, TestStatus, TracedColumn,
};
use crate::util::errors::ErrorKind;
use crate::util::time::rfc3339_millis;
use serde_json::Value;
use std::time::{Duration, SystemTime};

const VERSION: u32 = 1;

/// `event`, which happened at `time`, as a JSON object without a newline.
pub fn to_json(event: &Event, time: SystemTime) -> String {
    let line = |name| Object::line(name, time);
    let object = match event {
        Event::Warning(text) => line("warning").put("text", text.as_str()),
        Event::Waiting(text) => line("waiting").put("text", text.as_str()),
        Event::RunStarted { run_id, models } => line("run_started")
            .put("run_id", run_id.as_str())
            .put("models", models.clone()),
        Event::Sampled {
            source,
            column,
            after,
            why,
        } => line("sampled")
            .put("source", source.as_str())
            .put("column", column.as_deref())
            .put("after", after.as_deref())
            .put("why", why.as_deref()),
        Event::Deferred { models, from } => line("deferred")
            .put("models", models.clone())
            .put("from", from.as_str()),
        Event::Decided(decision) => line("decided")
            .put("model", decision.model.as_str())
            .put("action", decision.action.as_str())
            .put("why", decision.why.clone()),
        Event::Planned { model, plan } => line("planned")
            .put("model", model.as_str())
            .put("plan", plan.as_str()),
        Event::Placed {
            model,
            on_cluster,
            why,
        } => line("placed")
            .put("model", model.as_str())
            .put("on_cluster", *on_cluster)
            .put("why", why.as_str()),
        Event::UpToDate { model } => line("skipped").put("model", model.as_str()),
        Event::NotBuilt { model, why } => line("not_built")
            .put("model", model.as_str())
            .put("why", why.as_str()),
        Event::Traced { model, columns } => line("traced")
            .put("model", model.as_str())
            .put_all("columns", columns.iter().map(traced)),
        Event::Building { model, reads } => line("building")
            .put("model", model.as_str())
            .put("reads", reads.clone()),
        Event::Retrying { model, why } => line("retrying")
            .put("model", model.as_str())
            .put("why", why.as_str()),
        Event::Built(stats) => built(line("built"), stats),
        Event::Quarantined {
            model,
            rows,
            checks,
        } => {
            let counts = checks.iter();
            let counts = counts.fold(Object::new(), |all, (check, n)| all.put(check, *n));
            line("quarantined")
                .put("model", model.as_str())
                .put("rows", *rows)
                .put_object("checks", counts)
        }
        Event::LeftOut { model, rows } => line("left_out")
            .put("model", model.as_str())
            .put("rows", *rows),
        Event::ModelFailed { model, error, kind } => line("model_failed")
            .put("model", model.as_str())
            .put("error", error.as_str())
            .put("error_kind", kind.as_str()),
        Event::Analyzed { model, label, plan } => line("analyzed")
            .put("model", model.as_str())
            .put("label", label.as_str())
            .put("plan", plan.as_str()),
        Event::SnapshotKept { model, path } => line("snapshot_kept")
            .put("model", model.as_str())
            .put("path", path.as_str()),
        Event::Erased {
            model,
            keys,
            snapshots,
        } => line("erased")
            .put("model", model.as_str())
            .put("keys", *keys)
            .put("snapshots", *snapshots),
        Event::Published {
            model,
            table,
            rows,
            replaced,
            elapsed,
        } => line("published")
            .put("model", model.as_str())
            .put("table", table.as_str())
            .put("rows", *rows)
            .put("replaced", *replaced)
            .put("elapsed_ms", millis(*elapsed)),
        Event::NotPublished { model, why } => line("not_published")
            .put("model", model.as_str())
            .put("why", why.as_str()),
        Event::Tested { result, .. } => tested(line("tested"), result),
        Event::NoTests { why } => line("no_tests").put("why", why.as_str()),
        Event::TestsFinished(counts) => counted(line("tests_finished"), counts),
        Event::RunFinished {
            built,
            skipped,
            elapsed,
            tests,
        } => {
            let line = line("run_finished")
                .put("built", built.len())
                .put("skipped", *skipped)
                .put("elapsed_ms", millis(*elapsed));
            match tests {
                Some(counts) => line.put_object("tests", counted(Object::new(), counts)),
                None => line.put("tests", Value::Null),
            }
        }
        Event::Compacted(Compaction::Compacted {
            name,
            files_before,
            files_after,
            rows,
        }) => line("compacted")
            .put("model", name.as_str())
            .put("files_before", *files_before)
            .put("files_after", *files_after)
            .put("rows", *rows),
        Event::Compacted(Compaction::Skipped { name, reason }) => line("not_compacted")
            .put("model", name.as_str())
            .put("why", reason.as_str()),
        Event::RolledBack {
            model,
            snapshot,
            published,
        } => line("rolled_back")
            .put("model", model.as_str())
            .put("snapshot", snapshot.as_str())
            .put("published", published.as_deref()),
        Event::Renamed { from, to } => line("renamed")
            .put("from", from.as_str())
            .put("to", to.as_str()),
        Event::Removed { model, what, at } => line("removed")
            .put("model", model.as_str())
            .put("what", what.as_str())
            .put("at", at.as_str()),
        Event::RunFailed { error } => line("run_failed").put("error", error.as_str()),
        Event::Watching => line("watching"),
    };
    object.finish()
}

/// The last line of a command, with its error if it failed. A file without it is from a command
/// that was killed.
pub fn finished(error: Option<(&str, ErrorKind)>, time: SystemTime) -> String {
    let (text, kind) = error.unzip();
    Object::line("finished", time)
        .put("success", error.is_none())
        .put("error", text)
        .put("error_kind", kind.map(ErrorKind::as_str))
        .finish()
}

/// `rows` are those of the output, as in the results file.
fn built(line: Object, stats: &ModelStats) -> Object {
    let rows = stats.total_rows.unwrap_or(stats.rows_written);
    line.put("model", stats.name.as_str())
        .put("view", stats.view)
        .put("location", stats.location.as_str())
        .put("rows", (!stats.view).then_some(rows))
        .put("rows_written", (!stats.view).then_some(stats.rows_written))
        .put("bytes", (!stats.view).then_some(stats.bytes))
        .put("on_cluster", stats.cluster)
        .put("elapsed_ms", millis(stats.elapsed))
}

fn traced(column: &TracedColumn) -> Object {
    let object = Object::new()
        .put("name", column.name.as_str())
        .put("type", column.data_type.as_str());
    let Some(reads) = &column.reads else {
        return object.put("reads", Value::Null);
    };
    let reads = reads.iter().map(|(table, column)| {
        Object::new()
            .put("table", table.as_str())
            .put("column", column.as_str())
    });
    object.put_all("reads", reads)
}

fn tested(line: Object, result: &TestResult) -> Object {
    let status = match result.status {
        TestStatus::Passed => "passed",
        TestStatus::Failed => "failed",
        TestStatus::NotRun => "not_run",
    };
    line.put("kind", result.kind.as_str())
        .put("name", result.name.as_str())
        .put("status", status)
        .put("failing_rows", result.failing_rows)
        .put("error", result.error.as_deref())
}

fn counted(object: Object, counts: &TestCounts) -> Object {
    object
        .put("passed", counts.passed)
        .put("warned", counts.warned)
        .put("failed", counts.failed)
        .put("not_run", counts.not_run)
}

fn millis(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

/// The text of a JSON object that isn't closed yet. `serde_json`'s own map sorts its keys or not
/// depending on the features of other packages.
struct Object(String);

impl Object {
    fn new() -> Self {
        Self("{".to_string())
    }

    fn line(event: &str, time: SystemTime) -> Self {
        Self::new()
            .put("v", VERSION)
            .put("time", rfc3339_millis(time))
            .put("event", event)
    }

    fn put(self, key: &str, value: impl Into<Value>) -> Self {
        self.put_text(key, &value.into().to_string())
    }

    fn put_object(self, key: &str, value: Object) -> Self {
        self.put_text(key, &value.finish())
    }

    fn put_all(self, key: &str, values: impl Iterator<Item = Object>) -> Self {
        let values: Vec<String> = values.map(Object::finish).collect();
        self.put_text(key, &format!("[{}]", values.join(",")))
    }

    fn put_text(self, key: &str, value: &str) -> Self {
        let comma = if self.0.len() > 1 { "," } else { "" };
        Self(format!("{}{comma}{}:{value}", self.0, Value::from(key)))
    }

    fn finish(self) -> String {
        self.0 + "}"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::outcomes::{Action, Decision};
    use std::time::UNIX_EPOCH;

    const START: &str = r#"{"v":1,"time":"1970-01-01T00:00:00.000Z","event":"#;

    fn check(event: Event, expected: &str) {
        let json = to_json(&event, UNIX_EPOCH);
        assert_eq!(json, format!("{START}{expected}"));
        serde_json::from_str::<Value>(&json).unwrap();
    }

    fn stats(view: bool) -> ModelStats {
        ModelStats {
            name: "a".to_string(),
            location: "out/a.parquet".to_string(),
            rows_written: 5,
            total_rows: Some(9),
            bytes: 100,
            elapsed: Duration::from_millis(12),
            view,
            partitions: None,
            refresh: None,
            cluster: false,
        }
    }

    const COUNTS: TestCounts = TestCounts {
        passed: 3,
        warned: 1,
        failed: 0,
        not_run: 2,
    };

    // The lines are what other programs read: change one only together with `VERSION`.
    #[test]
    fn a_run_has_these_lines() {
        let model = || "a".to_string();
        let started = Event::RunStarted {
            run_id: "20260105T060001000000".to_string(),
            models: vec![model(), "b\n\"".to_string()],
        };
        check(
            started,
            r#""run_started","run_id":"20260105T060001000000","models":["a","b\n\""]}"#,
        );
        let decided = Event::Decided(Decision {
            model: model(),
            action: Action::Build,
            why: vec!["its SQL has changed".to_string()],
        });
        check(
            decided,
            r#""decided","model":"a","action":"build","why":["its SQL has changed"]}"#,
        );
        let column = |name: &str, reads| TracedColumn {
            name: name.to_string(),
            data_type: "Int64".to_string(),
            reads,
        };
        let from = vec![("o".to_string(), "id".to_string())];
        let traced = Event::Traced {
            model: model(),
            columns: vec![column("x", Some(from)), column("y", None)],
        };
        check(
            traced,
            r#""traced","model":"a","columns":[{"name":"x","type":"Int64","reads":[{"table":"o","column":"id"}]},{"name":"y","type":"Int64","reads":null}]}"#,
        );
        let building = Event::Building {
            model: model(),
            reads: vec!["o".to_string()],
        };
        check(building, r#""building","model":"a","reads":["o"]}"#);
        check(
            Event::Built(stats(false)),
            r#""built","model":"a","view":false,"location":"out/a.parquet","rows":9,"rows_written":5,"bytes":100,"on_cluster":false,"elapsed_ms":12}"#,
        );
        check(
            Event::Built(stats(true)),
            r#""built","model":"a","view":true,"location":"out/a.parquet","rows":null,"rows_written":null,"bytes":null,"on_cluster":false,"elapsed_ms":12}"#,
        );
        let failed = Event::ModelFailed {
            model: model(),
            error: "planning model 'a'".to_string(),
            kind: ErrorKind::Sql,
        };
        check(
            failed,
            r#""model_failed","model":"a","error":"planning model 'a'","error_kind":"sql"}"#,
        );
        let quarantined = Event::Quarantined {
            model: model(),
            rows: 3,
            checks: [
                ("a \"b\" not_null".to_string(), 2),
                ("c range".to_string(), 1),
            ]
            .into(),
        };
        check(
            quarantined,
            r#""quarantined","model":"a","rows":3,"checks":{"a \"b\" not_null":2,"c range":1}}"#,
        );
        let left_out = Event::LeftOut {
            model: model(),
            rows: 2,
        };
        check(left_out, r#""left_out","model":"a","rows":2}"#);
        check(
            Event::UpToDate { model: model() },
            r#""skipped","model":"a"}"#,
        );
        let finished = |tests| Event::RunFinished {
            built: vec![stats(false)],
            skipped: 1,
            elapsed: Duration::from_millis(20),
            tests,
        };
        check(
            finished(None),
            r#""run_finished","built":1,"skipped":1,"elapsed_ms":20,"tests":null}"#,
        );
        check(
            finished(Some(COUNTS)),
            r#""run_finished","built":1,"skipped":1,"elapsed_ms":20,"tests":{"passed":3,"warned":1,"failed":0,"not_run":2}}"#,
        );
    }

    #[test]
    fn tests_and_compactions_have_these_lines() {
        let result = TestResult {
            kind: "column".to_string(),
            name: "a.id unique".to_string(),
            status: TestStatus::Failed,
            failing_rows: Some(2),
            error: None,
        };
        let text = Some("only for people".to_string());
        check(
            Event::Tested { result, text },
            r#""tested","kind":"column","name":"a.id unique","status":"failed","failing_rows":2,"error":null}"#,
        );
        check(
            Event::TestsFinished(COUNTS),
            r#""tests_finished","passed":3,"warned":1,"failed":0,"not_run":2}"#,
        );
        let compacted = Compaction::Compacted {
            name: "a".to_string(),
            files_before: 3,
            files_after: 1,
            rows: 75,
        };
        check(
            Event::Compacted(compacted),
            r#""compacted","model":"a","files_before":3,"files_after":1,"rows":75}"#,
        );
        let skipped = Compaction::Skipped {
            name: "a".to_string(),
            reason: "a view".to_string(),
        };
        check(
            Event::Compacted(skipped),
            r#""not_compacted","model":"a","why":"a view"}"#,
        );
    }

    #[test]
    fn the_last_line_says_how_the_command_ended() {
        assert_eq!(
            finished(None, UNIX_EPOCH),
            format!(r#"{START}"finished","success":true,"error":null,"error_kind":null}}"#)
        );
        let error = Some(("1 of 2 tests failed", ErrorKind::TestsFailed));
        assert_eq!(
            finished(error, UNIX_EPOCH),
            format!(
                r#"{START}"finished","success":false,"error":"1 of 2 tests failed","error_kind":"tests_failed"}}"#
            )
        );
    }
}
