# With a stand-in for AWS, so no account is needed: `dev/run terraform`.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/a-role" }
  }
  mock_resource "aws_ecs_cluster" {
    defaults = { arn = "arn:aws:ecs:eu-north-1:123456789012:cluster/made" }
  }
  mock_resource "aws_ecs_task_definition" {
    defaults = {
      arn                  = "arn:aws:ecs:eu-north-1:123456789012:task-definition/pqflow:3"
      arn_without_revision = "arn:aws:ecs:eu-north-1:123456789012:task-definition/pqflow"
    }
  }
}

variables {
  name            = "pqflow"
  image           = "example/sales:1"
  sources         = ["s3://lake/raw/orders", "s3://lake/raw/customers.parquet"]
  output_dir      = "s3://lake/out/prod"
  subnets         = ["subnet-1"]
  security_groups = ["sg-1"]
}

run "nothing_that_was_not_asked_for" {
  assert {
    condition     = length(aws_scheduler_schedule.this) + length(aws_iam_role.schedule) == 0
    error_message = "There is a schedule."
  }
  assert {
    condition     = length(aws_cloudwatch_event_rule.failed) + length(aws_iam_role_policy.secrets) == 0
    error_message = "There is an alert, or a right to read secrets."
  }
  assert {
    condition     = output.cluster_arn == "arn:aws:ecs:eu-north-1:123456789012:cluster/made"
    error_message = "No cluster was made."
  }
  # What starts the task instead of the schedule.
  assert {
    condition = (jsondecode(output.run_task_policy).Statement[0].Resource == "arn:aws:ecs:eu-north-1:123456789012:task-definition/pqflow:*"
    && output.network_configuration.awsvpcConfiguration.assignPublicIp == "ENABLED")
    error_message = "The outputs don't start the task."
  }
}

run "the_task_only_reads_its_sources" {
  assert {
    condition = jsondecode(aws_iam_role_policy.storage.policy).Statement == [
      {
        Effect    = "Allow", Action = "s3:ListBucket", Resource = "arn:aws:s3:::lake",
        Condition = { StringLike = { "s3:prefix" = ["raw/orders", "raw/orders/*"] } }
      },
      {
        Effect    = "Allow", Action = "s3:ListBucket", Resource = "arn:aws:s3:::lake",
        Condition = { StringLike = { "s3:prefix" = ["raw/customers.parquet", "raw/customers.parquet/*"] } }
      },
      {
        Effect    = "Allow", Action = "s3:ListBucket", Resource = "arn:aws:s3:::lake",
        Condition = { StringLike = { "s3:prefix" = ["out/prod", "out/prod/*"] } }
      },
      {
        Effect = "Allow", Action = "s3:GetObject",
        Resource = [
          "arn:aws:s3:::lake/raw/orders", "arn:aws:s3:::lake/raw/orders/*",
          "arn:aws:s3:::lake/raw/customers.parquet", "arn:aws:s3:::lake/raw/customers.parquet/*"
        ]
      },
      {
        Effect   = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
        Resource = ["arn:aws:s3:::lake/out/prod/*"]
      },
    ]
    error_message = "The rights of the task changed: ${aws_iam_role_policy.storage.policy}"
  }
}

run "a_secret_is_only_named" {
  variables {
    environment = { PQFLOW_OUTPUT_DIR = "s3://lake/out/prod" }
    secrets = {
      DB_URL  = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:orders-AbCdEf:url::"
      API_KEY = "arn:aws:ssm:eu-north-1:123456789012:parameter/sales/key"
    }
  }
  assert {
    condition = jsondecode(aws_iam_role_policy.secrets[0].policy).Statement == [
      { Effect = "Allow", Action = "secretsmanager:GetSecretValue", Resource = ["arn:aws:secretsmanager:eu-north-1:123456789012:secret:orders-AbCdEf"] },
      { Effect = "Allow", Action = "ssm:GetParameters", Resource = ["arn:aws:ssm:eu-north-1:123456789012:parameter/sales/key"] },
    ]
    error_message = "The right to read the secrets changed."
  }
  assert {
    condition = jsondecode(aws_ecs_task_definition.this.container_definitions)[0].secrets == [
      { name = "API_KEY", valueFrom = var.secrets["API_KEY"] }, { name = "DB_URL", valueFrom = var.secrets["DB_URL"] }
    ]
    error_message = "The container doesn't get the secrets."
  }
  assert {
    condition = jsondecode(aws_ecs_task_definition.this.container_definitions)[0].environment == [
      { name = "AWS_REGION", value = "eu-north-1" }, { name = "PQFLOW_OUTPUT_DIR", value = "s3://lake/out/prod" }
    ]
    error_message = "The container doesn't get the environment."
  }
}

run "a_schedule_an_alert_and_a_cluster_that_exists" {
  variables {
    schedule        = "cron(0 3 * * ? *)"
    timeout_seconds = 600
    alert_topic     = "arn:aws:sns:eu-north-1:123456789012:alerts"
    cluster_arn     = "arn:aws:ecs:eu-north-1:123456789012:cluster/shared"
  }
  assert {
    condition     = length(aws_ecs_cluster.this) == 0 && aws_scheduler_schedule.this[0].target[0].arn == var.cluster_arn
    error_message = "The schedule doesn't use the given cluster."
  }
  assert {
    condition     = jsondecode(aws_iam_role_policy.schedule[0].policy).Statement[0].Condition.ArnEquals["ecs:cluster"] == var.cluster_arn
    error_message = "The schedule may start the task in another cluster."
  }
  assert {
    condition     = jsondecode(aws_ecs_task_definition.this.container_definitions)[0].entryPoint == ["/usr/bin/tini", "--", "timeout", "600", "sh", "-c"]
    error_message = "The time limit is missing."
  }
  assert {
    condition     = jsondecode(aws_cloudwatch_event_rule.failed[0].event_pattern).detail.taskDefinitionArn == [{ prefix = "arn:aws:ecs:eu-north-1:123456789012:task-definition/pqflow:" }]
    error_message = "The alert is for other tasks."
  }
}

run "a_secret_instead_of_its_arn_is_refused" {
  command = plan
  variables {
    secrets = { DB_URL = "postgres://user@host/db" }
  }
  expect_failures = [var.secrets]
}

run "a_source_below_the_outputs_is_refused" {
  command = plan
  variables {
    sources = ["s3://lake/out/prod/raw"]
  }
  expect_failures = [var.output_dir]
}

run "a_whole_bucket_is_refused" {
  command = plan
  variables {
    output_dir = "s3://lake"
  }
  expect_failures = [var.output_dir]
}
