resource "aws_cloudwatch_log_group" "pipeline" {
  name              = "/ecs/${var.project_name}"
  retention_in_days = var.log_retention_days
  tags              = local.common_tags
}

# Alert when the pipeline's ECS task stops with an error: any container exited
# non-zero, or the task never started (image pull, secrets/logging setup, no
# free subnet address). Same rule as mco-snodas terraform/alerts.tf, sent to
# the org-wide mco-ops-alerts topic (mco-aws stacks/account-baseline, whose
# policy lets this account's EventBridge rules publish).
#
# Replaces the task_failures alarm (2026-12-23): it watched TaskSetTaskCount <
# 0, which can never be true, had no action, and relied on Container Insights.

data "aws_sns_topic" "ops_alerts" {
  name = "mco-ops-alerts"
}

locals {
  alerts_log_group_url = "https://${var.aws_region}.console.aws.amazon.com/cloudwatch/home?region=${var.aws_region}#logsV2:log-groups/log-group/${replace(aws_cloudwatch_log_group.pipeline.name, "/", "$252F")}"
}

resource "aws_cloudwatch_event_rule" "task_failed" {
  name        = "${var.project_name}-task-failed"
  description = "An ${var.project_name} ECS task stopped with an error"

  event_pattern = jsonencode({
    source        = ["aws.ecs"]
    "detail-type" = ["ECS Task State Change"]
    detail = {
      clusterArn = [aws_ecs_cluster.drought.arn]
      lastStatus = ["STOPPED"]
      "$or" = [
        { containers = { exitCode = [{ "anything-but" = 0 }] } },
        { stopCode = ["TaskFailedToStart"] },
        { stopCode = ["SpotInterruption"] },
        { stoppedReason = [
          { prefix = "CannotPullContainer" },
          { prefix = "ResourceInitializationError" },
          { wildcard = "*nsufficient*" },
        ] },
      ]
    }
  })

  tags = local.common_tags
}

resource "aws_cloudwatch_event_target" "task_failed" {
  rule = aws_cloudwatch_event_rule.task_failed.name
  arn  = data.aws_sns_topic.ops_alerts.arn

  input_transformer {
    input_paths = {
      time       = "$.time"
      task       = "$.detail.taskArn"
      taskDef    = "$.detail.taskDefinitionArn"
      startedBy  = "$.detail.startedBy"
      stopCode   = "$.detail.stopCode"
      reason     = "$.detail.stoppedReason"
      exitCode   = "$.detail.containers[0].exitCode"
      exitReason = "$.detail.containers[0].reason"
    }
    input_template = <<-EOT
      {
        "alert": "${var.project_name}: ECS task stopped with an error",
        "time": "<time>",
        "task_definition": "<taskDef>",
        "started_by": "<startedBy>",
        "exit_code": "<exitCode>",
        "stop_code": "<stopCode>",
        "stopped_reason": "<reason>",
        "container_reason": "<exitReason>",
        "task": "<task>",
        "logs": "${local.alerts_log_group_url}"
      }
    EOT
  }
}
