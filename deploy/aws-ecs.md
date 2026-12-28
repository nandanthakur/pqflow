# pqflow on ECS Fargate with EventBridge Scheduler

Runs `pqflow run && pqflow test` as a Fargate task on a schedule. The project's
`pqflow.toml` (baked into the image) must point `[sources]` and `output_dir` at
`s3://<bucket>/<prefix>` and set `memory_limit = "3GB"` or lower, below the task's 4 GiB.

The [Terraform module](terraform/aws/README.md) makes the same without running commands by hand.

The image's `ENTRYPOINT` is `tini -- pqflow`, so arguments reach pqflow, not a shell. The task
definition below overrides the entrypoint (`entryPoint` replaces the image `ENTRYPOINT`,
`command` replaces `CMD`) to run a shell under tini.

## Identity

Three roles:

- A **task role**, trusted by `ecs-tasks.amazonaws.com`, for pqflow's storage access.
- A **task execution role** with `AmazonECSTaskExecutionRolePolicy`, to pull the image and write logs.
- A **schedule role**, trusted by `scheduler.amazonaws.com`, that may call `ecs:RunTask` on the
  task definition and `iam:PassRole` on both task roles.

```bash
cat > ecs-trust.json <<'JSON'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow",
 "Principal":{"Service":"ecs-tasks.amazonaws.com"},"Action":"sts:AssumeRole"}]}
JSON
aws iam create-role --role-name pqflow-task --assume-role-policy-document file://ecs-trust.json
aws iam create-role --role-name pqflow-execution --assume-role-policy-document file://ecs-trust.json
aws iam attach-role-policy --role-name pqflow-execution \
  --policy-arn arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy

cat > scheduler-trust.json <<'JSON'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow",
 "Principal":{"Service":"scheduler.amazonaws.com"},"Action":"sts:AssumeRole"}]}
JSON
aws iam create-role --role-name pqflow-schedule --assume-role-policy-document file://scheduler-trust.json
cat > schedule-policy.json <<'JSON'
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":"ecs:RunTask",
  "Resource":"arn:aws:ecs:<region>:<account-id>:task-definition/pqflow:*"},
 {"Effect":"Allow","Action":"iam:PassRole",
  "Resource":["arn:aws:iam::<account-id>:role/pqflow-task",
              "arn:aws:iam::<account-id>:role/pqflow-execution"]}]}
JSON
aws iam put-role-policy --role-name pqflow-schedule --policy-name run-pqflow \
  --policy-document file://schedule-policy.json
```

## Storage permissions

On the task role. pqflow lists the bucket, reads the sources and reads, writes and deletes
its outputs. Deletes are needed because replacing an output deletes its old objects.

```bash
cat > storage-policy.json <<'JSON'
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::<bucket>",
  "Condition":{"StringLike":{"s3:prefix":["<prefix>/sources/*","<prefix>/output/*"]}}},
 {"Effect":"Allow","Action":"s3:GetObject",
  "Resource":"arn:aws:s3:::<bucket>/<prefix>/sources/*"},
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],
  "Resource":"arn:aws:s3:::<bucket>/<prefix>/output/*"}]}
JSON
aws iam put-role-policy --role-name pqflow-task --policy-name pqflow-storage \
  --policy-document file://storage-policy.json
```

Here `s3://<bucket>/<prefix>/sources` holds the sources and `s3://<bucket>/<prefix>/output`
is `output_dir`. The task role's credentials reach pqflow through the container credentials
endpoint, which `object_store` reads from the environment; set `AWS_REGION` as below.

## Image

Use `ghcr.io/<owner>/pqflow:<tag>`, or ECR as
`<account-id>.dkr.ecr.<region>.amazonaws.com/<repository>:<tag>`. `<tag>` is a commit SHA or
release tag. A private GHCR package needs `repositoryCredentials` (a Secrets Manager secret)
on the container definition; the execution role then needs `secretsmanager:GetSecretValue`.

## Job

A Fargate task definition with 1 vCPU (`1024`) and 4 GiB (`4096`), a legal Fargate pair. The `timeout 7200` in `command` is the run deadline. The
guide uses public IPs on public subnets for egress to S3 and the registry; NAT or VPC
endpoints work too. Both `entryPoint` and `command` live in the task definition because ECS
`containerOverrides` cannot set `entryPoint`.

```bash
aws logs create-log-group --log-group-name /ecs/pqflow
aws logs put-retention-policy --log-group-name /ecs/pqflow --retention-in-days <days>

cat > taskdef.json <<'JSON'
{
  "family": "pqflow",
  "requiresCompatibilities": ["FARGATE"],
  "networkMode": "awsvpc",
  "cpu": "1024",
  "memory": "4096",
  "taskRoleArn": "arn:aws:iam::<account-id>:role/pqflow-task",
  "executionRoleArn": "arn:aws:iam::<account-id>:role/pqflow-execution",
  "containerDefinitions": [{
    "name": "pqflow",
    "image": "ghcr.io/<owner>/pqflow:<tag>",
    "essential": true,
    "entryPoint": ["/usr/bin/tini", "--", "sh", "-c"],
    "command": ["timeout 7200 sh -c 'pqflow run && pqflow test'"],
    "environment": [{"name": "AWS_REGION", "value": "<region>"}],
    "logConfiguration": {
      "logDriver": "awslogs",
      "options": {
        "awslogs-group": "/ecs/pqflow",
        "awslogs-region": "<region>",
        "awslogs-stream-prefix": "pqflow"
      }
    }
  }]
}
JSON
aws ecs register-task-definition --cli-input-json file://taskdef.json
aws ecs create-cluster --cluster-name pqflow
```

## Schedule

An EventBridge Scheduler schedule using the universal `ecs:runTask` target. The task
definition already holds the entrypoint, so the target input carries no overrides. [A new file or a webhook](events.md#aws)
can start the job as well.

```bash
aws scheduler create-schedule --name pqflow-nightly \
  --schedule-expression "cron(0 3 * * ? *)" \
  --flexible-time-window '{"Mode":"OFF"}' \
  --target '{
    "Arn": "arn:aws:scheduler:::aws-sdk:ecs:runTask",
    "RoleArn": "arn:aws:iam::<account-id>:role/pqflow-schedule",
    "Input": "{\"Cluster\":\"pqflow\",\"TaskDefinition\":\"pqflow\",\"LaunchType\":\"FARGATE\",\"NetworkConfiguration\":{\"AwsvpcConfiguration\":{\"Subnets\":[\"<subnet-id>\"],\"SecurityGroups\":[\"<security-group-id>\"],\"AssignPublicIp\":\"ENABLED\"}}}"
  }'
```

## Overlapping runs

ECS `RunTask` has no concurrency policy, so a second task can start while the first runs. Set
`remote_lock = true` in `pqflow.toml`, so that it fails before it
changes anything ([the lock](../docs/outputs.md#locking-a-remote-output_dir)). Also keep the schedule interval longer than the longest
run. The task definition wraps the pipeline in `timeout 7200` (seconds; keep it below the
schedule interval), so a stuck run exits non-zero and is stopped on time. This guide adds no
pre-run check for a running task.

## Logs

Container output goes to the CloudWatch log group `/ecs/pqflow` (retention set above).

```bash
aws logs tail /ecs/pqflow --follow
```

## Alerts

An EventBridge rule on `ECS Task State Change` events for the `pqflow` task definition,
matching stopped tasks whose container exit code is not 0, sent to an SNS topic.

```bash
cat > pattern.json <<'JSON'
{
  "source": ["aws.ecs"],
  "detail-type": ["ECS Task State Change"],
  "detail": {
    "lastStatus": ["STOPPED"],
    "taskDefinitionArn": [{"prefix": "arn:aws:ecs:<region>:<account-id>:task-definition/pqflow:"}],
    "containers": {"exitCode": [{"anything-but": 0}]}
  }
}
JSON
aws events put-rule --name pqflow-failed --event-pattern file://pattern.json
aws events put-targets --rule pqflow-failed --targets "Id=sns,Arn=<topic-arn>"
```

A task stopped without an exit code (for example one that failed to pull its image) has no
`exitCode`; optionally add a second rule matching `stopCode` values other than
`EssentialContainerExited`.
The SNS topic needs a policy that lets `events.amazonaws.com` publish to it.
