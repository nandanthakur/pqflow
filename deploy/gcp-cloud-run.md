# pqflow on Cloud Run Jobs with Cloud Scheduler

Runs `pqflow run && pqflow test` as a Cloud Run job started by Cloud Scheduler. The project's
`pqflow.toml` (baked into the image) must point `[sources]` and `output_dir` at
`gs://<bucket>/<prefix>` and set `memory_limit = "3GB"` or lower, below the job's 4 GiB.

The image's `ENTRYPOINT` is `tini -- pqflow`. `--command` replaces the image `ENTRYPOINT` and
`--args` replaces `CMD`, so the job below runs a shell under tini.

## Identity

Two service accounts: a runtime account for the job, and a scheduler account that calls it.

```bash
gcloud iam service-accounts create pqflow-job --project <project-id>
gcloud iam service-accounts create pqflow-scheduler --project <project-id>
```

The scheduler account gets `roles/run.invoker` on the job; that binding is in Schedule, after the job exists.

## Storage permissions

On the runtime account: `roles/storage.objectViewer` on the source bucket and
`roles/storage.objectAdmin` on the output bucket (deletes are needed for swaps). Sources and
outputs use the `gs://<bucket>/<prefix>` form.

```bash
gcloud storage buckets add-iam-policy-binding gs://<source-bucket> \
  --member "serviceAccount:pqflow-job@<project-id>.iam.gserviceaccount.com" \
  --role roles/storage.objectViewer
gcloud storage buckets add-iam-policy-binding gs://<bucket> \
  --member "serviceAccount:pqflow-job@<project-id>.iam.gserviceaccount.com" \
  --role roles/storage.objectAdmin
```

Sources live in `gs://<source-bucket>/<prefix>` and outputs in `gs://<bucket>/<prefix>`, so the job cannot write to its sources. Cloud Run jobs give the container
the runtime account through the metadata server, which `object_store` uses; this was
checked in its source, not run.

## Image

`<region>-docker.pkg.dev/<project-id>/<repository>/pqflow:<tag>` (Artifact Registry), or
`ghcr.io/<owner>/pqflow:<tag>` if the package is public. `<tag>` is a commit SHA or release
tag. For Artifact Registry, also grant the runtime account read access:

```bash
gcloud artifacts repositories add-iam-policy-binding <repository> --location <region> \
  --member "serviceAccount:pqflow-job@<project-id>.iam.gserviceaccount.com" \
  --role roles/artifactregistry.reader
```

## Job

2 vCPU and 4 GiB (a legal pair), one task, no retries, and a task timeout below the schedule
interval. `--args` is a comma-separated list; the script has no comma, so it stays one item.

```bash
gcloud run jobs create pqflow --region <region> \
  --image <region>-docker.pkg.dev/<project-id>/<repository>/pqflow:<tag> \
  --service-account pqflow-job@<project-id>.iam.gserviceaccount.com \
  --cpu 2 --memory 4Gi \
  --task-timeout 7200s --max-retries 0 --tasks 1 --parallelism 1 \
  --command /usr/bin/tini \
  --args "--,sh,-c,pqflow run && pqflow test"
```

The flags were checked against `gcloud run jobs create --help` as documented; the command was
not run.

## Schedule

[A new file or a webhook](events.md#google-cloud) can start the job as well. The scheduler account
needs `roles/run.invoker` on the job, so bind it first:

```bash
gcloud run jobs add-iam-policy-binding pqflow --region <region> \
  --member "serviceAccount:pqflow-scheduler@<project-id>.iam.gserviceaccount.com" \
  --role roles/run.invoker
```

Then create the schedule:

```bash
gcloud scheduler jobs create http pqflow-nightly --location <region> \
  --schedule "0 3 * * *" \
  --http-method POST \
  --uri "https://run.googleapis.com/v2/projects/<project-id>/locations/<region>/jobs/pqflow:run" \
  --oauth-service-account-email pqflow-scheduler@<project-id>.iam.gserviceaccount.com
```

## Overlapping runs

Cloud Scheduler does not check for a running execution. Set `remote_lock = true` in `pqflow.toml`, so
that a second run fails before it changes anything
([the lock](../docs/outputs.md#locking-a-remote-output_dir)). The other guard is the interval: `--task-timeout` (7200s above) must be shorter than the schedule interval,
and `--max-retries 0` stops a failed task from starting again on its own.

## Logs

Cloud Logging, filtered by:

```text
resource.type="cloud_run_job"
resource.labels.job_name="pqflow"
```

```bash
gcloud run jobs executions list --job pqflow --region <region>
gcloud logging read 'resource.type="cloud_run_job" AND resource.labels.job_name="pqflow"' \
  --project <project-id> --limit 100
```

## Alerts

A Cloud Monitoring alert policy on `run.googleapis.com/job/completed_execution_count`
filtered to `metric.labels.result="failed"` for the job, notifying the channel
`<channel-id>` (a log-based metric on the job's error logs also works).

```bash
cat > alert.json <<'JSON'
{
  "displayName": "pqflow failed",
  "combiner": "OR",
  "conditions": [{
    "displayName": "failed executions",
    "conditionThreshold": {
      "filter": "metric.type=\"run.googleapis.com/job/completed_execution_count\" AND resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"pqflow\" AND metric.labels.result=\"failed\"",
      "comparison": "COMPARISON_GT",
      "thresholdValue": 0,
      "duration": "0s",
      "aggregations": [{"alignmentPeriod": "300s", "perSeriesAligner": "ALIGN_SUM"}]
    }
  }],
  "notificationChannels": ["projects/<project-id>/notificationChannels/<channel-id>"]
}
JSON
gcloud monitoring policies create --policy-from-file alert.json --project <project-id>
```
