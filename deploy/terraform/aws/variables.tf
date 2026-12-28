variable "name" {
  description = "Name of the task definition, and the start of the name of everything else. Different for each environment of an account."
  type        = string

  validation {
    condition     = can(regex("^[a-zA-Z][a-zA-Z0-9_-]{0,39}$", var.name))
    error_message = "The name has to start with a letter and can have up to 40 letters, digits, - and _."
  }
}

variable "image" {
  description = "Image of your project, with a tag that never changes, such as a commit. Its pqflow.toml has remote_lock = true."
  type        = string
}

variable "sources" {
  description = "Folders and files that the models read, as s3://<bucket>/<path>. The task may read them, and never write there."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for url in var.sources : can(regex("^s3://[^/*?]+/[^*?]*[^/*?]$", url))])
    error_message = "Write each source as s3://<bucket>/<path>, without a / at the end and without * or ?."
  }
}

variable "output_dir" {
  description = "output_dir of pqflow.toml, as s3://<bucket>/<path>. The task may read, write and delete below it. The bucket has to exist."
  type        = string

  validation {
    condition     = can(regex("^s3://[^/*?]+/[^*?]*[^/*?]$", var.output_dir))
    error_message = "Write output_dir as s3://<bucket>/<path>, without a / at the end and without * or ?."
  }
  validation {
    condition     = alltrue([for url in var.sources : !startswith("${url}/", "${var.output_dir}/")])
    error_message = "A source is inside output_dir, where the task may delete files."
  }
}

variable "command" {
  description = "What the task runs, in a shell."
  type        = string
  default     = "pqflow run && pqflow test"
}

variable "environment" {
  description = "Environment variables, such as those that pqflow.toml names. They can be read in the task definition, so a password goes into `secrets`."
  type        = map(string)
  default     = {}
}

variable "secrets" {
  description = "Environment variables with a secret value: for each the ARN of a secret of Secrets Manager or of a parameter of SSM, never the value."
  type        = map(string)
  default     = {}

  validation {
    condition = alltrue([
      for arn in values(var.secrets) : can(regex("^arn:[^:]+:(secretsmanager:[^:]+:[0-9]{12}:secret:.+|ssm:[^:]+:[0-9]{12}:parameter/.+)$", arn))
    ])
    error_message = "Give the ARN of a secret of Secrets Manager or of a parameter of SSM, not the secret itself."
  }
}

variable "schedule" {
  description = "When to run, as a schedule expression of EventBridge Scheduler such as cron(0 3 * * ? *). Without it, something else starts the task: see the outputs."
  type        = string
  default     = null
}

variable "schedule_timezone" {
  description = "Time zone of the schedule, such as Europe/Stockholm."
  type        = string
  default     = "UTC"
}

variable "timeout_seconds" {
  description = "A run that takes longer is stopped and counts as failed. Keep it below the time between two runs."
  type        = number
  default     = 7200
}

variable "cpu" {
  description = "CPU units, 1024 for each vCPU. Fargate allows only some pairs with memory."
  type        = number
  default     = 1024
}

variable "memory" {
  description = "Memory in MiB. memory_limit of pqflow.toml stays about 1 GB below it."
  type        = number
  default     = 4096
}

variable "architecture" {
  description = "Processor that the image is for: X86_64 or ARM64."
  type        = string
  default     = "X86_64"

  validation {
    condition     = contains(["X86_64", "ARM64"], var.architecture)
    error_message = "The architecture is X86_64 or ARM64."
  }
}

variable "cluster_arn" {
  description = "An ECS cluster that exists. Without it, the module makes one."
  type        = string
  default     = null
}

variable "subnets" {
  description = "Subnets of the task. It has to reach S3, the registry of the image, CloudWatch Logs and the source databases."
  type        = list(string)
}

variable "security_groups" {
  description = "Security groups of the task. pqflow needs no incoming traffic."
  type        = list(string)
}

variable "assign_public_ip" {
  description = "Whether the task gets a public address. A public subnet needs it to reach anything; a private one with NAT or VPC endpoints doesn't."
  type        = bool
  default     = true
}

variable "log_retention_days" {
  description = "Days that CloudWatch keeps the log."
  type        = number
  default     = 30
}

variable "alert_topic" {
  description = "ARN of an SNS topic that hears of failed runs. Its policy has to let events.amazonaws.com publish. Without it there is no alert."
  type        = string
  default     = null
}
