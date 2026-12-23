# Starts the Greeting Workflow at 8 a.m. New York time on weekdays.
resource "temporalns_schedule" "weekday" {
  schedule_id        = "weekday-greeting"
  workflow_id        = "weekday-greeting"
  workflow_type      = "Greeting"
  workflow_args_json = jsonencode(["Ada"])
  task_queue         = "demo"
  hour               = 8
  minute             = 0
  days_of_week       = [1, 2, 3, 4, 5]
  time_zone          = "America/New_York"
}

# Starts the Report Workflow every 15 minutes.
resource "temporalns_schedule" "interval" {
  schedule_id   = "report"
  workflow_id   = "report"
  workflow_type = "Report"
  task_queue    = "demo"
  intervals     = ["15m"]
}
