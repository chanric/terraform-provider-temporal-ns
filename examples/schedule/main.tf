terraform {
  required_providers {
    temporalns = {
      source = "chanric/temporal-ns"
    }
  }
}

provider "temporalns" {
  endpoint  = "localhost:7233"
  namespace = "default"
}

variable "hour" {
  type    = number
  default = 8
}

variable "exclusions_json" {
  type    = string
  default = null
}

variable "start_at" {
  type    = string
  default = null
}

variable "end_at" {
  type    = string
  default = null
}

variable "time_zone" {
  type    = string
  default = "UTC"
}

variable "catchup_window" {
  type    = string
  default = null
}

variable "jitter" {
  type    = string
  default = null
}

variable "action_limit" {
  type    = number
  default = null
}

variable "start_paused" {
  type    = bool
  default = null
}

variable "paused" {
  type    = bool
  default = null
}

variable "overlap_policy" {
  type    = string
  default = "Skip"
}

variable "workflow_args_json" {
  type    = string
  default = null
}

resource "temporalns_schedule" "weekday" {
  schedule_id        = "weekday-demo"
  workflow_id        = "weekday-greeting"
  workflow_type      = "Greeting"
  workflow_args_json = var.workflow_args_json == null ? null : jsonencode(jsondecode(var.workflow_args_json))
  task_queue         = "demo"
  hour               = var.hour
  minute             = 0
  days_of_week       = [1, 2, 3, 4, 5]
  exclusions_json    = var.exclusions_json == null ? null : jsonencode(jsondecode(var.exclusions_json))
  start_at           = var.start_at
  end_at             = var.end_at
  time_zone          = var.time_zone
  overlap_policy     = var.overlap_policy
  catchup_window     = var.catchup_window
  jitter             = var.jitter
  action_limit       = var.action_limit
  start_paused       = var.start_paused
  paused             = var.paused
}
