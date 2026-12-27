data "temporalns_worker_deployment" "billing" {
  name = "billing"
}

output "current_build_id" {
  value = data.temporalns_worker_deployment.billing.current_build_id
}
