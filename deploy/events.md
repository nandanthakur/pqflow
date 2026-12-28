# Start a run from an event

The recipes for [AWS](aws-ecs.md), [Google Cloud](gcp-cloud-run.md), [Azure](azure-container-apps.md) and
[Kubernetes](kubernetes/cronjob.yaml) start pqflow on a schedule. Here, a new file in a bucket or a webhook
starts the same container. pqflow itself doesn't listen for anything: something in your cloud receives the event
and starts the job that the recipe made.

- [Before you start](#before-you-start)
- [AWS](#aws)
- [Google Cloud](#google-cloud)
- [Azure](#azure)
- [Kubernetes](#kubernetes)

## Before you start

- **A short schedule may be all you need.** A run skips the models whose files didn't change, so one every 15
  minutes costs little and needs nothing below. This doesn't hold for models that read a database or a web API: each
  run builds those again.
- **Set `remote_lock = true`** in `pqflow.toml` ([the lock](../docs/outputs.md#locking-a-remote-output_dir)). An event
  doesn't know whether a run is going on. The second run then fails before it changes anything, instead of
  both writing the same outputs.
- **Keep the schedule as well**, for example once a day. What arrives during a run may be too late for it, and the run
  that its own event starts fails on the lock. The next run finds it, as pqflow looks at the files and not at the event.
- **Never let the outputs start a run.** If `output_dir` is in the same bucket as the sources, only events
  of the sources' folder may count. Otherwise each run starts the next one, for ever.
- **One run for many files.** Each file is an event, and each event starts a container. When files come in groups,
  let whoever writes them add an empty file to a folder of its own at the end, such as
  `<prefix>/ready/2026-03-01`, and start the run from that folder's events. It must not be in a source's folder.
- **A webhook only says that something happened.** The recipes pass nothing from it to pqflow, so that a stranger who
  finds the address can't choose what runs. They can still start runs, which cost money: check a secret.

A caller that can log in to your cloud needs no webhook. This is all it has to run, for example at the end of a CI job:

| | |
|---|---|
| AWS | `aws ecs run-task --cluster pqflow --task-definition pqflow --launch-type FARGATE --network-configuration ...` |
| Google Cloud | `gcloud run jobs execute pqflow --region <region>` |
| Azure | `az containerapp job start --name pqflow --resource-group <resource-group>` |
| Kubernetes | `kubectl create job pqflow-$(date +%s) --from=cronjob/pqflow` |

The commands for the clouds were written from the providers' documentation and not run against an account; the AWS
CLI accepts the arguments of its own. The two functions were run with a stand-in for the cloud, and the command for
Kubernetes on a cluster.

## AWS

Both use the cluster, the task definition and the roles of [the ECS recipe](aws-ecs.md).

### A new file

S3 sends its events to EventBridge, where a rule starts the task. First a role for the rule, with the same rights as the
schedule's:

```bash
cat > events-trust.json <<'JSON'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow",
 "Principal":{"Service":"events.amazonaws.com"},"Action":"sts:AssumeRole"}]}
JSON
aws iam create-role --role-name pqflow-events --assume-role-policy-document file://events-trust.json
aws iam put-role-policy --role-name pqflow-events --policy-name run-pqflow \
  --policy-document file://schedule-policy.json   # from the ECS recipe
```

Then turn the events on. The command replaces all notifications of the bucket, so look first whether it has some, with
`aws s3api get-bucket-notification-configuration --bucket <bucket>`, and keep them in the new value:

```bash
aws s3api put-bucket-notification-configuration --bucket <bucket> \
  --notification-configuration '{"EventBridgeConfiguration":{}}'
```

The rule, for the sources' folder only:

```bash
cat > new-file.json <<'JSON'
{
  "source": ["aws.s3"],
  "detail-type": ["Object Created"],
  "detail": {
    "bucket": {"name": ["<bucket>"]},
    "object": {"key": [{"prefix": "<prefix>/sources/"}]}
  }
}
JSON
aws events put-rule --name pqflow-new-file --event-pattern file://new-file.json

cat > targets.json <<'JSON'
[{
  "Id": "pqflow",
  "Arn": "arn:aws:ecs:<region>:<account-id>:cluster/pqflow",
  "RoleArn": "arn:aws:iam::<account-id>:role/pqflow-events",
  "EcsParameters": {
    "TaskDefinitionArn": "arn:aws:ecs:<region>:<account-id>:task-definition/pqflow",
    "LaunchType": "FARGATE",
    "NetworkConfiguration": {"awsvpcConfiguration": {
      "Subnets": ["<subnet-id>"], "SecurityGroups": ["<security-group-id>"], "AssignPublicIp": "ENABLED"}}
  }
}]
JSON
aws events put-targets --rule pqflow-new-file --targets file://targets.json
```

### A webhook

A Lambda function with an address of its own checks the secret and starts the task. `webhook.py`:

```python
import hmac
import json
import os

import boto3

ecs = boto3.client("ecs")


def handler(event, context):
    given = event["headers"].get("x-webhook-secret", "")
    if not hmac.compare_digest(given.encode(), os.environ["WEBHOOK_SECRET"].encode()):
        return {"statusCode": 403}
    started = ecs.run_task(
        cluster="pqflow",
        taskDefinition="pqflow",
        launchType="FARGATE",
        networkConfiguration=json.loads(os.environ["NETWORK"]),
    )
    if started["failures"]:
        raise RuntimeError(started["failures"])
    return {"statusCode": 202}
```

Its role is trusted by `lambda.amazonaws.com` and has `AWSLambdaBasicExecutionRole` and the policy
`schedule-policy.json` of the ECS recipe. The function's address is public, so the secret is what protects it:

```bash
zip webhook.zip webhook.py
cat > environment.json <<JSON
{"Variables": {
  "WEBHOOK_SECRET": "$(openssl rand -hex 32)",
  "NETWORK": "{\"awsvpcConfiguration\":{\"subnets\":[\"<subnet-id>\"],\"securityGroups\":[\"<security-group-id>\"],\"assignPublicIp\":\"ENABLED\"}}"
}}
JSON
aws lambda create-function --function-name pqflow-webhook --runtime python3.13 \
  --handler webhook.handler --zip-file fileb://webhook.zip \
  --role arn:aws:iam::<account-id>:role/pqflow-webhook --environment file://environment.json
aws lambda create-function-url-config --function-name pqflow-webhook --auth-type NONE
aws lambda add-permission --function-name pqflow-webhook --statement-id url \
  --action lambda:InvokeFunctionUrl --principal "*" --function-url-auth-type NONE
aws lambda add-permission --function-name pqflow-webhook --statement-id url-invoke \
  --action lambda:InvokeFunction --principal "*" --invoked-via-function-url
```

The sender posts to the `FunctionUrl` that this prints, with the secret from `environment.json` in the header
`X-Webhook-Secret`; delete the file afterwards. Many services sign the body instead of sending a secret, such as GitHub in
`X-Hub-Signature-256`. Check the signature as their documentation says, in place of the first lines.

## Google Cloud

Both use the job of [the Cloud Run recipe](gcp-cloud-run.md). Give them a service account that may start it:

```bash
gcloud iam service-accounts create pqflow-events --project <project-id>
gcloud run jobs add-iam-policy-binding pqflow --region <region> \
  --member "serviceAccount:pqflow-events@<project-id>.iam.gserviceaccount.com" \
  --role roles/run.invoker
```

### A new file

Eventarc can't start a job itself, and it sends the events of a whole bucket. A workflow between them picks the
folder and starts the job, without waiting for its end. `pqflow-new-file.yaml`:

```yaml
main:
  params: [event]
  steps:
    - only_sources:
        switch:
          - condition: ${not(text.match_regex(event.data.name, "^<prefix>/sources/"))}
            return: "not a source"
    - run:
        call: googleapis.run.v2.projects.locations.jobs.run
        args:
          name: projects/<project-id>/locations/<region>/jobs/pqflow
          body: {}
          connector_params:
            skip_polling: true
```

```bash
for role in roles/eventarc.eventReceiver roles/workflows.invoker roles/logging.logWriter; do
  gcloud projects add-iam-policy-binding <project-id> --role "$role" \
    --member "serviceAccount:pqflow-events@<project-id>.iam.gserviceaccount.com"
done
gcloud projects add-iam-policy-binding <project-id> --role roles/pubsub.publisher \
  --member "serviceAccount:$(gcloud storage service-agent --project <project-id>)"

gcloud workflows deploy pqflow-new-file --location <region> --source pqflow-new-file.yaml \
  --service-account pqflow-events@<project-id>.iam.gserviceaccount.com
gcloud eventarc triggers create pqflow-new-file --location <bucket-region> \
  --destination-workflow pqflow-new-file --destination-workflow-location <region> \
  --event-filters type=google.cloud.storage.object.v1.finalized \
  --event-filters bucket=<source-bucket> \
  --service-account pqflow-events@<project-id>.iam.gserviceaccount.com
```

### A webhook

A function checks the secret and starts the job. `main.py`, with `functions-framework` and `google-cloud-run` in
`requirements.txt`:

```python
import hmac
import os

import functions_framework
from google.cloud import run_v2


@functions_framework.http
def webhook(request):
    given = request.headers.get("X-Webhook-Secret", "")
    if not hmac.compare_digest(given.encode(), os.environ["WEBHOOK_SECRET"].encode()):
        return "", 403
    run_v2.JobsClient().run_job(name=os.environ["JOB"])
    return "", 202
```

```bash
openssl rand -hex 32 | tr -d '\n' | gcloud secrets create pqflow-webhook --data-file=-
gcloud secrets add-iam-policy-binding pqflow-webhook --role roles/secretmanager.secretAccessor \
  --member "serviceAccount:pqflow-events@<project-id>.iam.gserviceaccount.com"
gcloud functions deploy pqflow-webhook --gen2 --region <region> --runtime python313 \
  --source . --entry-point webhook --trigger-http --allow-unauthenticated --max-instances 1 \
  --service-account pqflow-events@<project-id>.iam.gserviceaccount.com \
  --set-env-vars JOB=projects/<project-id>/locations/<region>/jobs/pqflow \
  --set-secrets WEBHOOK_SECRET=pqflow-webhook:latest
```

What the AWS part says about signatures holds here too.

## Azure

Both use the job of [the Container Apps recipe](azure-container-apps.md) and a logic app, which needs no code. In the
portal, create one and turn on its system-assigned identity. Let the identity start the job, with the role *Container Apps
Jobs Operator* on the job, or a custom role that has only `Microsoft.App/jobs/start/action`. The first can also read the
job's secrets.

The logic app has a trigger and one action:

| | |
|---|---|
| Trigger for a new file | Azure Event Grid, *When a resource event occurs*: the storage account, the event type `Microsoft.Storage.BlobCreated`, and as prefix filter `/blobServices/default/containers/<source-container>/` |
| Trigger for a webhook | *When an HTTP request is received*. Its address contains a signature, which is the secret: whoever has the address can start a run |
| Action | *HTTP*, method `POST`, authentication *Managed identity* with the audience `https://management.azure.com/`, and the address below |

```text
https://management.azure.com/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.App/jobs/pqflow/start?api-version=2023-05-01
```

A job with the trigger type `Event`, which waits for messages in a queue, doesn't fit: the container has to remove the message
itself, and pqflow doesn't. The job would start again and again.

## Kubernetes

`kubectl create job --from=cronjob/pqflow` starts the job of [`cronjob.yaml`](kubernetes/cronjob.yaml) at once. Whoever
runs it needs only this in pqflow's namespace:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: start-pqflow
rules:
  - apiGroups: [batch]
    resources: [cronjobs]
    resourceNames: [pqflow]
    verbs: [get]
  - apiGroups: [batch]
    resources: [jobs]
    verbs: [create]
```

`concurrencyPolicy: Forbid` counts only the jobs that the schedule started, so `remote_lock` is needed here too. To
receive events of a bucket or webhooks in the cluster itself, use a tool made for it, such as Argo Events.
