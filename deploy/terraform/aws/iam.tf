# Three roles: what pqflow may do, what ECS needs to start it, and what the schedule needs to start the task.

locals {
  s3 = "arn:${data.aws_partition.current.partition}:s3:::"
  # `<bucket>/<path>` of each.
  source_paths = [for url in distinct(var.sources) : trimprefix(url, "s3://")]
  output_path  = trimprefix(var.output_dir, "s3://")

  # An ARN can end in the field of a secret, which its permission doesn't name.
  secret_arns    = distinct([for arn in values(var.secrets) : join(":", slice(split(":", arn), 0, 7)) if strcontains(arn, ":secretsmanager:")])
  parameter_arns = distinct([for arn in values(var.secrets) : arn if strcontains(arn, ":ssm:")])
}

resource "aws_iam_role" "task" {
  name = "${var.name}-task"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id } }
    }]
  })
}

resource "aws_iam_role_policy" "storage" {
  name = "storage"
  role = aws_iam_role.task.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      # One for each, because the condition belongs to one bucket.
      [for path in distinct(concat(local.source_paths, [local.output_path])) : {
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = "${local.s3}${split("/", path)[0]}"
        Condition = { StringLike = {
          "s3:prefix" = [for end in ["", "/*"] : "${join("/", slice(split("/", path), 1, length(split("/", path))))}${end}"]
        } }
      }],
      length(local.source_paths) == 0 ? [] : [{
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = flatten([for path in local.source_paths : ["${local.s3}${path}", "${local.s3}${path}/*"]])
      }],
      [{
        # To replace an output, pqflow deletes its old files.
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
        Resource = ["${local.s3}${local.output_path}/*"]
      }],
    )
  })
}

resource "aws_iam_role" "execution" {
  name = "${var.name}-execution"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "secrets" {
  count = length(var.secrets) == 0 ? 0 : 1

  name = "secrets"
  role = aws_iam_role.execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      length(local.secret_arns) == 0 ? [] : [{
        Effect   = "Allow"
        Action   = "secretsmanager:GetSecretValue"
        Resource = local.secret_arns
      }],
      length(local.parameter_arns) == 0 ? [] : [{
        Effect   = "Allow"
        Action   = "ssm:GetParameters"
        Resource = local.parameter_arns
      }],
    )
  })
}

resource "aws_iam_role" "schedule" {
  count = var.schedule == null ? 0 : 1

  name = "${var.name}-schedule"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id } }
    }]
  })
}

resource "aws_iam_role_policy" "schedule" {
  count = var.schedule == null ? 0 : 1

  name   = "run-task"
  role   = aws_iam_role.schedule[0].id
  policy = local.run_task_policy
}

locals {
  # Also an output, for whatever starts the task without a schedule.
  run_task_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = "ecs:RunTask"
        Resource  = "${aws_ecs_task_definition.this.arn_without_revision}:*"
        Condition = { ArnEquals = { "ecs:cluster" = local.cluster_arn } }
      },
      {
        Effect    = "Allow"
        Action    = "iam:PassRole"
        Resource  = [aws_iam_role.task.arn, aws_iam_role.execution.arn]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      },
    ]
  })
}
