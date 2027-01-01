//! Events as OpenLineage ones, the JSON that data catalogues such as Marquez and DataHub take:
//! what `--openlineage` writes or sends.
//!
//! Each model is a job, and each build of it a run with a `START` and one of `COMPLETE`, `FAIL`
//! and `ABORT`. A skipped model has none. Which data a model reads and writes is given by the
//! caller (`Jobs`), since an `Event` has only the names in the project.

use crate::events::event::Event;
use crate::events::outcomes::{ModelStats, TracedColumn};
use crate::util::time::rfc3339_millis;
use serde_json::{json, Map, Value};
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::time::{SystemTime, UNIX_EPOCH};

const PRODUCER: &str = "https://github.com/nandanthakur/pqflow";
const EVENT: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";
const SCHEMA: &str = "1-1-1/SchemaDatasetFacet.json";
const COLUMN_LINEAGE: &str = "1-2-0/ColumnLineageDatasetFacet.json";
const STATISTICS: &str = "1-0-2/OutputStatisticsOutputDatasetFacet.json";
const ERROR: &str = "1-0-1/ErrorMessageRunFacet.json";

/// The name that every tool has for the same data, or else a name within the project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Dataset {
    pub(crate) namespace: String,
    pub(crate) name: String,
}

/// The models of a project, as jobs.
pub(crate) struct Jobs {
    pub(crate) namespace: String,
    /// Each source, and the output of each model, by its name in the project.
    pub(crate) datasets: BTreeMap<String, Dataset>,
    /// What each model reads, by those names.
    pub(crate) reads: BTreeMap<String, Vec<String>>,
}

/// Turns the events of one run into OpenLineage ones.
pub(crate) struct Converter {
    jobs: Jobs,
    run_id: String,
    columns: BTreeMap<String, Vec<TracedColumn>>,
    /// The id of each model that has started and not ended.
    running: BTreeMap<String, String>,
    /// The models that were built. One that can't be published afterwards fails once more.
    built: Vec<String>,
}

impl Converter {
    pub(crate) fn new(jobs: Jobs) -> Self {
        Self {
            jobs,
            run_id: String::new(),
            columns: BTreeMap::new(),
            running: BTreeMap::new(),
            built: Vec::new(),
        }
    }

    /// What `event`, which happened at `time`, is in OpenLineage: nothing for most.
    pub(crate) fn convert(&mut self, event: &Event, time: SystemTime) -> Vec<Value> {
        match event {
            Event::RunStarted { run_id, .. } => {
                self.run_id.clone_from(run_id);
                Vec::new()
            }
            Event::Traced { model, columns } => {
                self.columns.insert(model.clone(), columns.clone());
                Vec::new()
            }
            Event::Building { model, .. } => vec![self.start(model, time)],
            Event::Built(stats) => {
                self.built.push(stats.name.clone());
                let statistics = (!stats.view).then(|| statistics(stats));
                self.end(&stats.name, "COMPLETE", json!({}), statistics, time)
            }
            Event::ModelFailed { model, error, .. } if !self.built.contains(model) => {
                let message = facet(
                    ERROR,
                    json!({ "message": error, "programmingLanguage": "Rust" }),
                );
                self.end(
                    model,
                    "FAIL",
                    json!({ "errorMessage": message }),
                    None,
                    time,
                )
            }
            _ => Vec::new(),
        }
    }

    /// The end of each model that was being built when the run stopped.
    pub(crate) fn finish(&mut self, time: SystemTime) -> Vec<Value> {
        let left: Vec<String> = self.running.keys().cloned().collect();
        let ends = left.iter();
        ends.flat_map(|model| self.end(model, "ABORT", json!({}), None, time))
            .collect()
    }

    fn start(&mut self, model: &str, time: SystemTime) -> Value {
        let id = self.run_uuid(model, time);
        self.running.insert(model.to_string(), id.clone());
        self.event("START", model, &id, json!({}), None, time)
    }

    /// The end of `model`, after its start if it had none: a view is never `Building`, and a
    /// model can fail before it is.
    fn end(
        &mut self,
        model: &str,
        how: &str,
        run_facets: Value,
        statistics: Option<Value>,
        time: SystemTime,
    ) -> Vec<Value> {
        let start = match self.running.contains_key(model) {
            true => None,
            false => Some(self.start(model, time)),
        };
        let id = self.running.remove(model).unwrap_or_default();
        let end = self.event(how, model, &id, run_facets, statistics, time);
        start.into_iter().chain([end]).collect()
    }

    fn event(
        &self,
        how: &str,
        model: &str,
        id: &str,
        run_facets: Value,
        statistics: Option<Value>,
        time: SystemTime,
    ) -> Value {
        let reads = self.jobs.reads.get(model).into_iter().flatten();
        let inputs = reads.filter_map(|table| self.jobs.datasets.get(table));
        let inputs = inputs.map(|d| json!({ "namespace": d.namespace, "name": d.name }));
        let output = self.jobs.datasets.get(model).map(|d| {
            let statistics = statistics.into_iter();
            let statistics = statistics.map(|s| ("outputStatistics".to_string(), s));
            json!({
                "namespace": d.namespace,
                "name": d.name,
                "facets": self.column_facets(model),
                "outputFacets": statistics.collect::<Map<_, _>>(),
            })
        });
        json!({
            "eventType": how,
            "eventTime": rfc3339_millis(time),
            "producer": PRODUCER,
            "schemaURL": EVENT,
            "run": { "runId": id, "facets": run_facets },
            "job": { "namespace": self.jobs.namespace, "name": model, "facets": {} },
            "inputs": inputs.collect::<Vec<_>>(),
            "outputs": output.into_iter().collect::<Vec<_>>(),
        })
    }

    fn column_facets(&self, model: &str) -> Value {
        let Some(columns) = self.columns.get(model) else {
            return json!({});
        };
        let fields = columns.iter();
        let fields = fields.map(|c| json!({ "name": c.name, "type": c.data_type }));
        let schema = facet(SCHEMA, json!({ "fields": fields.collect::<Vec<_>>() }));
        // One that can't be followed is left out, and not said to be made of nothing.
        let traced = columns.iter();
        let traced = traced.filter_map(|c| Some((c.name.clone(), self.fields(c.reads.as_ref()?))));
        let lineage = json!({ "fields": traced.collect::<Map<_, _>>() });
        json!({ "schema": schema, "columnLineage": facet(COLUMN_LINEAGE, lineage) })
    }

    fn fields(&self, reads: &[(String, String)]) -> Value {
        let fields = reads.iter().filter_map(|(table, column)| {
            let from = self.jobs.datasets.get(table)?;
            Some(json!({ "namespace": from.namespace, "name": from.name, "field": column }))
        });
        json!({ "inputFields": fields.collect::<Vec<_>>() })
    }

    /// A UUID of version 7: the time, and bits that are others for each run and model.
    fn run_uuid(&self, model: &str, time: SystemTime) -> String {
        let millis = time.duration_since(UNIX_EPOCH).unwrap_or_default();
        let millis = millis.as_millis() as u64 & 0xffff_ffff_ffff;
        let bits = |salt: u8| {
            let output = self
                .jobs
                .datasets
                .get(model)
                .map(|d| (&d.namespace, &d.name));
            let mut hasher = DefaultHasher::new();
            (salt, &self.run_id, &self.jobs.namespace, model, output).hash(&mut hasher);
            hasher.finish()
        };
        let (a, b) = (bits(0), bits(1));
        format!(
            "{:08x}-{:04x}-7{:03x}-{:04x}-{:012x}",
            millis >> 16,
            millis & 0xffff,
            a & 0xfff,
            0x8000 | (b >> 48) & 0x3fff,
            b & 0xffff_ffff_ffff
        )
    }
}

/// The rows that the run wrote. An incremental run doesn't know how large its part is.
fn statistics(stats: &ModelStats) -> Value {
    let mut values = json!({ "rowCount": stats.rows_written });
    if stats.total_rows.is_none() {
        values["size"] = json!(stats.bytes);
    }
    facet(STATISTICS, values)
}

fn facet(schema: &str, mut values: Value) -> Value {
    values["_producer"] = json!(PRODUCER);
    values["_schemaURL"] = json!(format!("https://openlineage.io/spec/facets/{schema}"));
    values
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::errors::ErrorKind;
    use std::time::Duration;

    fn dataset(namespace: &str, name: &str) -> Dataset {
        Dataset {
            namespace: namespace.to_string(),
            name: name.to_string(),
        }
    }

    fn converter() -> Converter {
        let datasets = [
            ("orders", dataset("s3://raw", "orders")),
            ("a", dataset("file", "/out/a.parquet")),
        ];
        let mut converter = Converter::new(Jobs {
            namespace: "shop".to_string(),
            datasets: datasets.map(|(name, d)| (name.to_string(), d)).into(),
            reads: [("a".to_string(), vec!["orders".to_string()])].into(),
        });
        let started = Event::RunStarted {
            run_id: "1".to_string(),
            models: vec!["a".to_string()],
        };
        assert!(converter.convert(&started, UNIX_EPOCH).is_empty());
        converter
    }

    fn building() -> Event {
        Event::Building {
            model: "a".to_string(),
            reads: Vec::new(),
        }
    }

    fn failed() -> Event {
        Event::ModelFailed {
            model: "a".to_string(),
            error: "no such column".to_string(),
            kind: ErrorKind::Sql,
        }
    }

    fn built(view: bool, total_rows: Option<u64>) -> Event {
        Event::Built(ModelStats {
            name: "a".to_string(),
            location: String::new(),
            rows_written: 5,
            total_rows,
            bytes: 100,
            elapsed: Duration::ZERO,
            view,
            partitions: None,
            refresh: None,
            cluster: false,
        })
    }

    fn types(events: &[Value]) -> Vec<&str> {
        let types = events.iter().map(|e| e["eventType"].as_str().unwrap());
        types.collect()
    }

    #[test]
    fn a_build_is_a_run_with_what_it_reads_and_writes() {
        let mut converter = converter();
        let column = |name: &str, reads| TracedColumn {
            name: name.to_string(),
            data_type: "Int64".to_string(),
            reads,
        };
        let from = vec![("orders".to_string(), "id".to_string())];
        let traced = Event::Traced {
            model: "a".to_string(),
            columns: vec![column("x", Some(from)), column("y", None)],
        };
        assert!(converter.convert(&traced, UNIX_EPOCH).is_empty());
        let start = converter.convert(&building(), UNIX_EPOCH).remove(0);
        let end = converter.convert(&built(false, None), UNIX_EPOCH).remove(0);
        assert_eq!(start["eventType"], "START");
        assert_eq!(end["eventType"], "COMPLETE");
        assert_eq!(start["run"]["runId"], end["run"]["runId"]);
        assert_eq!(end["eventTime"], "1970-01-01T00:00:00.000Z");
        assert_eq!(
            end["job"],
            json!({ "namespace": "shop", "name": "a", "facets": {} })
        );
        assert_eq!(
            end["inputs"],
            json!([{ "namespace": "s3://raw", "name": "orders" }])
        );
        let output = &end["outputs"][0];
        assert_eq!(output["name"], "/out/a.parquet");
        assert_eq!(
            output["facets"]["schema"]["fields"],
            json!([{ "name": "x", "type": "Int64" }, { "name": "y", "type": "Int64" }])
        );
        assert_eq!(
            output["facets"]["columnLineage"]["fields"],
            json!({ "x": { "inputFields": [
                { "namespace": "s3://raw", "name": "orders", "field": "id" }
            ] } })
        );
        let statistics = &output["outputFacets"]["outputStatistics"];
        assert_eq!(
            (&statistics["rowCount"], &statistics["size"]),
            (&json!(5), &json!(100))
        );
        assert!(converter.finish(UNIX_EPOCH).is_empty());
    }

    #[test]
    fn a_part_of_an_output_has_no_size() {
        let end = converter().convert(&built(false, Some(9)), UNIX_EPOCH);
        let statistics = &end[1]["outputs"][0]["outputFacets"]["outputStatistics"];
        assert_eq!(statistics["rowCount"], 5);
        assert!(statistics.get("size").is_none());
    }

    #[test]
    fn what_ends_without_a_start_gets_one() {
        let events = converter().convert(&built(true, None), UNIX_EPOCH);
        assert_eq!(types(&events), ["START", "COMPLETE"]);
        let events = converter().convert(&failed(), UNIX_EPOCH);
        assert_eq!(types(&events), ["START", "FAIL"]);
        let message = &events[1]["run"]["facets"]["errorMessage"]["message"];
        assert_eq!(message, "no such column");
    }

    #[test]
    fn a_publish_that_fails_is_no_second_end() {
        let mut converter = converter();
        converter.convert(&built(false, None), UNIX_EPOCH);
        assert!(converter.convert(&failed(), UNIX_EPOCH).is_empty());
    }

    #[test]
    fn a_model_that_was_stopped_is_aborted() {
        let mut converter = converter();
        converter.convert(&building(), UNIX_EPOCH);
        assert_eq!(types(&converter.finish(UNIX_EPOCH)), ["ABORT"]);
    }

    #[test]
    fn a_run_id_is_a_uuid_of_version_7() {
        let time = UNIX_EPOCH + Duration::from_millis(0x0123_4567_89ab);
        let id = converter().run_uuid("a", time);
        let parts: Vec<&str> = id.split('-').collect();
        let lengths: Vec<usize> = parts.iter().map(|p| p.len()).collect();
        assert_eq!(lengths, [8, 4, 4, 4, 12], "{id}");
        assert_eq!(parts[..2], ["01234567", "89ab"]);
        assert!(parts[2].starts_with('7'), "{id}");
        assert!(parts[3].starts_with(['8', '9', 'a', 'b']), "{id}");
        assert_ne!(id, converter().run_uuid("b", time));
    }
}
