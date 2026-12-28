output "cluster_arn" {
  description = "The ECS cluster that the task runs in."
  value       = local.cluster_arn
}

output "task_definition_arn" {
  description = "The task definition, with its revision."
  value       = aws_ecs_task_definition.this.arn
}

output "network_configuration" {
  description = "The network of the task, in the form that RunTask takes."
  value = {
    awsvpcConfiguration = {
      subnets        = var.subnets
      securityGroups = var.security_groups
      assignPublicIp = var.assign_public_ip ? "ENABLED" : "DISABLED"
    }
  }
}

output "run_task_policy" {
  description = "IAM policy, as JSON, with what a program needs to start the task: Airflow, a webhook or a person."
  value       = local.run_task_policy
}

output "task_role_name" {
  description = "The role of pqflow itself. Attach a policy for what else your project uses, such as the KMS key of a bucket."
  value       = aws_iam_role.task.name
}

output "execution_role_name" {
  description = "The role that ECS starts the task with. Attach a policy if a secret or the image needs more, such as a KMS key."
  value       = aws_iam_role.execution.name
}

output "log_group_name" {
  description = "Where the log is."
  value       = aws_cloudwatch_log_group.this.name
}
