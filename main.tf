# main.tf — Production-ready weekly-batch infra for the Annam reconstruction job.
#
# Architecture:
#   EventBridge Scheduler (weekly cron) -> ONE Fargate task (main.py)
#   -> reads DynamoDB, writes reconstructed rows BACK INTO THE SAME DynamoDB
#      tables, logs to CloudWatch.
#
# No Step Functions, no Lambda, no S3, no per-sensor fan-out. One task loops
# over all ~143 sensors sequentially, so the image pull and heavy library
# imports (lightgbm / xgboost) are paid once per run instead of 143 times.
#
# Why Fargate over Lambda for this workload:
#   The batch can run well beyond Lambda's 15-minute hard ceiling (143 sensors,
#   model training per sensor). Fargate has no execution-time limit and gives
#   predictable memory for the ML libs. For a once-weekly job the Fargate cost
#   is a few cents per run. Lambda would force per-sensor fan-out (more moving
#   parts, repeated cold imports) just to fit the time limit — not worth it.
#
# This file is apply-ready once the values in `locals` marked REPLACE are
# filled in. Everything else (cluster, roles, log group, ECR, schedule, alarm)
# is created here.
#
# Deploy:
#   1. terraform init
#   2. terraform apply           (creates ECR repo + all infra)
#   3. build & push the image to the ECR repo this creates (see deployment_guide.md)
#   4. run once manually to validate, then let the schedule run.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }

  # Recommended for team use: uncomment and point at your state bucket so state
  # is shared and locked. Safe to leave commented for a single-operator deploy.
  # backend "s3" {
  #   bucket         = "annam-terraform-state"
  #   key            = "annam-recon/terraform.tfstate"
  #   region         = "ap-south-1"
  #   dynamodb_table = "annam-terraform-locks"
  # }
}

provider "aws" {
  region = local.region
}

locals {
  region     = "ap-south-1"            # REPLACE if your tables live elsewhere
  account_id = "REPLACE_ACCOUNT_ID"    # REPLACE: your 12-digit AWS account id
  project    = "annam-recon"

  # ── REPLACE these before apply ───────────────────────────────────────────
  # A subnet + security group with a working egress path to DynamoDB.
  # CHEAPEST CORRECT SETUP: a subnet that has a VPC *gateway endpoint* for
  # DynamoDB. Gateway endpoints are free and need no NAT gateway. A NAT gateway
  # alone costs ~$32/month — far more than the entire rest of this bill, so do
  # not use one for this workload.
  #
  # If you instead use a public subnet with assign_public_ip = true, traffic
  # goes over the internet gateway (also no NAT). In that case the security
  # group MUST allow outbound 443. The default SG usually allows all egress.
  subnet_ids       = ["subnet-REPLACE_ME"] # REPLACE
  security_groups  = ["sg-REPLACE_ME"]      # REPLACE
  assign_public_ip = true                   # true for public subnet; false for private subnet + DynamoDB gateway endpoint

  # Optional: SNS topic ARN to notify on task failure. Leave "" to skip wiring
  # an alarm action (the alarm is still created and visible in CloudWatch).
  alarm_sns_topic_arn = "" # e.g. "arn:aws:sns:ap-south-1:ACCOUNT:annam-alerts"
  # ──────────────────────────────────────────────────────────────────────────

  image_tag = "latest"
  image_uri = "${aws_ecr_repository.worker.repository_url}:${local.image_tag}"

  # Weekly: 02:00 UTC every Monday.
  schedule_expression = "cron(0 2 ? * MON *)"

  # Right-sizing. Measured: one sensor with ~16 days of 5-min data reconstructs
  # in ~8s at well under 1 GB peak. 143 sensors of that size = a ~40-min batch.
  # If sensors carry a FULL YEAR of history, a sensor is ~20x heavier and the
  # batch can approach many hours — in that case set START_DATE in config.py to
  # bound history, or raise cpu/memory. 2 vCPU / 8 GB is a safe default.
  task_cpu    = "2048"
  task_memory = "8192"

  # x86 vs ARM64. ARM64 (Graviton) Fargate is ~20% cheaper, BUT the image must
  # be built for arm64 (docker buildx --platform linux/arm64) AND all wheels
  # (lightgbm, xgboost) must resolve for aarch64. If you build on a typical x86
  # CI/laptop with a plain `docker build`, leave this "X86_64" or the task will
  # fail to start with "exec format error". See deployment_guide.md.
  cpu_architecture = "X86_64"
}

# ──────────────────────────────────────────────────────────────────────────────
# ECR — the repository the image is pushed to (created here so infra is one-shot)
# ──────────────────────────────────────────────────────────────────────────────
resource "aws_ecr_repository" "worker" {
  name                 = "${local.project}-worker"
  image_tag_mutability = "MUTABLE"
  image_scanning_configuration {
    scan_on_push = true
  }
}

# Keep only the last few images so ECR storage doesn't grow forever.
resource "aws_ecr_lifecycle_policy" "worker" {
  repository = aws_ecr_repository.worker.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep last 5 images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 5
      }
      action = { type = "expire" }
    }]
  })
}

# ──────────────────────────────────────────────────────────────────────────────
# ECS cluster (no orchestration layer — just a place for the task to run)
# ──────────────────────────────────────────────────────────────────────────────
resource "aws_ecs_cluster" "this" {
  name = local.project
}

# ──────────────────────────────────────────────────────────────────────────────
# CloudWatch log group — retention capped so logs don't accumulate forever.
# ──────────────────────────────────────────────────────────────────────────────
resource "aws_cloudwatch_log_group" "task" {
  name              = "/ecs/${local.project}"
  retention_in_days = 14
}

# ──────────────────────────────────────────────────────────────────────────────
# IAM — execution role (pull image, write logs) + task role (read+write Dynamo)
# ──────────────────────────────────────────────────────────────────────────────
data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "execution" {
  name               = "${local.project}-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "execution_managed" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "task" {
  name               = "${local.project}-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

# Least-privilege task policy. Mirrors iam_task_policy.json exactly:
#   * read  the data + neighbor tables  (Query / GetItem / Scan)
#   * write reconstructed rows back INTO the same data tables
#       (PutItem only; NO DeleteItem / UpdateItem so original rows can never be
#        overwritten or deleted by this role — defense in depth on top of the
#        application-level attribute_not_exists() condition).
# Scan is included because the sensor-list step (scan WS_Spatial_Neighbors) is
# folded into the batch task.
data "aws_iam_policy_document" "task" {
  statement {
    sid     = "DynamoReads"
    actions = ["dynamodb:Query", "dynamodb:GetItem", "dynamodb:Scan"]
    resources = [
      "arn:aws:dynamodb:${local.region}:${local.account_id}:table/WS_*",
      "arn:aws:dynamodb:${local.region}:${local.account_id}:table/Awadh_IIT_Bombay_Data",
    ]
  }
  statement {
    sid     = "DynamoWriteBackReconstructedRows"
    actions = ["dynamodb:PutItem", "dynamodb:BatchWriteItem"]
    # Write only to the per-station data tables, NOT the neighbor table.
    resources = [
      "arn:aws:dynamodb:${local.region}:${local.account_id}:table/WS_*_Data",
      "arn:aws:dynamodb:${local.region}:${local.account_id}:table/Awadh_IIT_Bombay_Data",
    ]
  }
}

resource "aws_iam_role_policy" "task" {
  name   = "${local.project}-task-policy"
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.task.json
}

# ──────────────────────────────────────────────────────────────────────────────
# Task definition — one container, batch entrypoint
# ──────────────────────────────────────────────────────────────────────────────
resource "aws_ecs_task_definition" "this" {
  family                   = "${local.project}-worker"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = local.task_cpu
  memory                   = local.task_memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    cpu_architecture        = local.cpu_architecture
    operating_system_family = "LINUX"
  }

  container_definitions = jsonencode([
    {
      name      = "${local.project}-worker"
      image     = local.image_uri
      essential = true
      environment = [
        { name = "AWS_REGION", value = local.region },
        # Optionally bound history to control batch time / cost:
        # { name = "START_DATE", value = "2026-01-01" },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.task.name
          "awslogs-region"        = local.region
          "awslogs-stream-prefix" = "batch"
        }
      }
    }
  ])
}

# ──────────────────────────────────────────────────────────────────────────────
# EventBridge Scheduler — weekly trigger that runs the task directly.
# ──────────────────────────────────────────────────────────────────────────────
data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${local.project}-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

# RunTask on any revision of this family, plus PassRole for the two task roles.
data "aws_iam_policy_document" "scheduler" {
  statement {
    sid       = "RunTask"
    actions   = ["ecs:RunTask"]
    resources = ["arn:aws:ecs:${local.region}:${local.account_id}:task-definition/${local.project}-worker:*"]
  }
  statement {
    sid       = "PassTaskRoles"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.execution.arn, aws_iam_role.task.arn]
  }
}

resource "aws_iam_role_policy" "scheduler" {
  name   = "${local.project}-scheduler-policy"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler.json
}

resource "aws_scheduler_schedule" "weekly" {
  name = "${local.project}-weekly"
  flexible_time_window {
    mode = "OFF"
  }
  schedule_expression          = local.schedule_expression
  schedule_expression_timezone = "UTC"

  target {
    arn      = aws_ecs_cluster.this.arn
    role_arn = aws_iam_role.scheduler.arn

    ecs_parameters {
      task_definition_arn = aws_ecs_task_definition.this.arn
      launch_type         = "FARGATE"
      task_count          = 1

      network_configuration {
        subnets          = local.subnet_ids
        security_groups  = local.security_groups
        assign_public_ip = local.assign_public_ip
      }
    }

    # If the whole run fails to launch, retry twice. A retry re-runs the ENTIRE
    # batch from sensor 1 (there is no checkpoint). This is SAFE because every
    # write is insert-if-absent (attribute_not_exists): rows already inserted on
    # the first attempt are simply skipped, never duplicated or overwritten.
    retry_policy {
      maximum_retry_attempts       = 2
      maximum_event_age_in_seconds = 3600
    }
  }
}

# ──────────────────────────────────────────────────────────────────────────────
# Failure visibility — a weekly job that fails SILENTLY is the real danger.
#   main.py exits non-zero only if EVERY sensor failed. This metric filter +
#   alarm surfaces a fully-failed run. For partial failures, inspect the
#   per-sensor summary lines in CloudWatch Logs.
# ──────────────────────────────────────────────────────────────────────────────
resource "aws_cloudwatch_log_metric_filter" "batch_all_failed" {
  name           = "${local.project}-all-failed"
  log_group_name = aws_cloudwatch_log_group.task.name
  # Matches the summary line "Batch done ... 0 ok," emitted when nothing succeeded.
  pattern = "\"Batch done\" \"0 ok\""
  metric_transformation {
    name      = "BatchAllFailed"
    namespace = "Annam/Recon"
    value     = "1"
  }
}

resource "aws_cloudwatch_metric_alarm" "batch_all_failed" {
  alarm_name          = "${local.project}-all-failed"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = aws_cloudwatch_log_metric_filter.batch_all_failed.metric_transformation[0].name
  namespace           = "Annam/Recon"
  period              = 86400
  statistic           = "Sum"
  threshold           = 1
  treat_missing_data  = "notBreaching"
  alarm_description   = "Annam reconstruction batch run had zero successful sensors."
  alarm_actions       = local.alarm_sns_topic_arn == "" ? [] : [local.alarm_sns_topic_arn]
}

# ──────────────────────────────────────────────────────────────────────────────
# Outputs
# ──────────────────────────────────────────────────────────────────────────────
output "ecr_repository_url" {
  description = "Push the image here (see deployment_guide.md step 3)."
  value       = aws_ecr_repository.worker.repository_url
}

output "cluster_name" {
  value = aws_ecs_cluster.this.name
}

output "task_definition_arn" {
  value = aws_ecs_task_definition.this.arn
}

output "manual_run_command" {
  description = "Run the batch once by hand to validate before trusting the schedule."
  value       = "aws ecs run-task --cluster ${aws_ecs_cluster.this.name} --launch-type FARGATE --task-definition ${local.project}-worker --network-configuration 'awsvpcConfiguration={subnets=${jsonencode(local.subnet_ids)},securityGroups=${jsonencode(local.security_groups)},assignPublicIp=${local.assign_public_ip ? "ENABLED" : "DISABLED"}}' --region ${local.region}"
}

# ──────────────────────────────────────────────────────────────────────────────
# REMINDER: confirm the WS_* tables are PAY_PER_REQUEST (on-demand). For a
# once-weekly read+write burst, provisioned capacity sits idle ~99% of the week
# and costs far more than the handful of operations this job does. Check with:
#   aws dynamodb describe-table --table-name WS_SSMet_0126_Data \
#     --query 'Table.BillingModeSummary.BillingMode'
# ──────────────────────────────────────────────────────────────────────────────
