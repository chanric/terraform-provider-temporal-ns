resource "temporalns_task_queue_config" "billing" {
  task_queue              = "billing"
  task_queue_type         = "Activity"
  queue_rate_limit        = 100
  fairness_key_rate_limit = 10

  fairness_weight_overrides = {
    enterprise = 5
    free       = 0.5
  }
}
