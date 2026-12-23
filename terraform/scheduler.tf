# EventBridge Scheduler fires at 10:00 PM America/Denver (Mountain Time) every day.
# The scheduler honors DST automatically: 10 PM MST (UTC-7) in winter,
# 10 PM MDT (UTC-6) in summer.
resource "aws_scheduler_schedule" "nightly" {
  name       = "${var.project_name}-nightly"
  group_name = "default"

  flexible_time_window {
    mode = "OFF" # start at exactly the scheduled time
  }

  schedule_expression          = var.schedule_time     # cron(0 22 * * ? *)
  schedule_expression_timezone = var.schedule_timezone # America/Denver

  target {
    arn      = aws_ecs_cluster.drought.arn
    role_arn = aws_iam_role.scheduler.arn

    ecs_parameters {
      task_definition_arn = aws_ecs_task_definition.pipeline.arn
      # Fargate Spot (since 2026-12-23, mco-aws audit). AWS can stop a
      # Spot task with two minutes' warning; the task-failed rule
      # reports it, and the next scheduled run catches up.
      capacity_provider_strategy {
        capacity_provider = "FARGATE_SPOT"
        weight            = 1
      }
      task_count = 1

      network_configuration {
        assign_public_ip = var.assign_public_ip
        subnets          = local.resolved_subnet_ids
        security_groups  = local.fargate_security_group_ids
      }
    }

    retry_policy {
      maximum_retry_attempts       = 1    # Spot: one retry for a failed launch (not a stop mid-run)
      maximum_event_age_in_seconds = 3600 # drop if not started within 1 h
    }
  }
}
