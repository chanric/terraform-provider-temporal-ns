resource "temporalns_worker_deployment_current" "worker" {
  deployment_name  = "billing"
  build_id         = "build-1"
  allow_no_pollers = true
}

# Sends 10% of new Workflows to build-2.
resource "temporalns_worker_deployment_current" "ramping" {
  deployment_name = "invoicing"
  build_id        = "build-1"

  ramping = {
    build_id   = "build-2"
    percentage = 10
  }
}
