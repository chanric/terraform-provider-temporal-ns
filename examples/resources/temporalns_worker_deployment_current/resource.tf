resource "temporalns_worker_deployment_current" "worker" {
  deployment_name  = "billing"
  build_id         = "build-1"
  allow_no_pollers = true
}
