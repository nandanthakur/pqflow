# pqflow on AWS with Terraform

A Terraform module that makes what [the ECS recipe](../../aws-ecs.md) makes with commands: a container job on ECS Fargate, its
permissions, its schedule, its log and an alert. A change is then a pull request, and a second environment is the same
module with other values. It needs Terraform 1.9 or newer; pqflow itself doesn't change.

```hcl
module "pqflow" {
  source = "github.com/nandanthakur/pqflow//deploy/terraform/aws?ref=<release>"

  name       = "pqflow-prod"
  image      = "<account-id>.dkr.ecr.eu-north-1.amazonaws.com/sales:<tag>"
  sources    = ["s3://<bucket>/sources"]
  output_dir = "s3://<bucket>/output"
  schedule   = "cron(0 3 * * ? *)"

  environment = { PQFLOW_OUTPUT_DIR = "s3://<bucket>/output" }
  secrets     = { ORDERS_DB_URL = "<ARN of a secret>" }

  subnets         = ["<subnet-id>"]
  security_groups = ["<security-group-id>"]
  alert_topic     = "<ARN of an SNS topic>"
}
```

[`example/`](example/main.tf) is a whole configuration, for the project of
[`examples/production`](../../../examples/production/README.md). [`variables.tf`](variables.tf) describes every value.
`<release>` is one after 0.4.1, which doesn't have the module yet; until then, name a commit of `main`.

**It hasn't been applied to an AWS account yet.** Its tests use a stand-in for AWS, so look at what
`terraform plan` shows before you apply it, and try it in a test account first.

## Before you apply it

- **The bucket and the network exist.** The module takes them and never makes or removes one, so `terraform destroy` can't
  delete your data. Turn on the bucket's versioning to get old outputs back.
- **The image is in a registry**, with your models and `pqflow.toml` in it ([Deploying](../../../docs/deploying.md)).
- **`pqflow.toml` has `remote_lock = true`** and a `memory_limit` about 1 GB below `memory`. ECS doesn't stop a second
  run from starting; [the lock](../../../docs/outputs.md#locking-a-remote-output_dir) makes it fail before it changes anything.
- **The values say the same as `pqflow.toml`.** `sources` and `output_dir` only give the permissions. The project
  gets its own paths from its file, or from `environment`.

## What the task may do

It lists and reads below `sources`, and reads, writes and deletes below `output_dir`. It can't write to a source,
nor read anything else in the buckets. A project that needs more, such as a bucket encrypted with your own KMS key or a
file that it publishes elsewhere, gets another policy on the role that the output `task_role_name` names.

## Secrets

`secrets` takes the ARN of a secret in Secrets Manager, or of a parameter in SSM, and never the value: Terraform keeps
values in its state file. ECS reads the secret when a run starts and gives it to pqflow as an environment variable. Only
the execution role may read it, not pqflow's. For one field of a JSON secret, end the ARN with `:<field>::`.

## Without a schedule

Leave `schedule` out, and [Airflow](../../airflow.md), [a webhook or a new file](../../events.md), or another program starts the task. The outputs
have what it needs: `cluster_arn`, `task_definition_arn`, `network_configuration`, and `run_task_policy`, the policy for
whoever starts it. By hand:

```bash
aws ecs run-task --launch-type FARGATE \
  --cluster "$(terraform output -raw cluster_arn)" \
  --task-definition "$(terraform output -raw task_definition_arn)" \
  --network-configuration "$(terraform output -json network_configuration)"
```

`terraform output` shows the outputs of your own configuration, so pass on those you use, as
`output "cluster_arn" { value = module.pqflow.cluster_arn }`.

## The time limit and the alert

- `timeout_seconds` ends a run that takes too long, which then counts as failed. The outputs stay as they were. Keep it below
  the time between two runs.
- `alert_topic` hears of each run that failed, that ran out of time or that couldn't start, as when the image is
  missing. The policy of the topic has to let `events.amazonaws.com` publish. The module doesn't change it.
- The log is in the group that the output `log_group_name` names: `aws logs tail /ecs/<name> --follow`.
