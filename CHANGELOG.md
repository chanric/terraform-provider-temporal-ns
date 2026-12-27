## Unreleased

UPGRADE NOTES:

* `temporalns_schedule` now manages Workflow timeouts, retry policy, memo, and search attributes. If any of these were set outside Terraform, the next plan removes them unless you add them to the configuration.

FEATURES:

* **New Resource:** `temporalns_task_queue_config`
* **New Resource:** `temporalns_search_attribute`, for self-hosted Temporal
* **New Data Source:** `temporalns_worker_deployment`
* `temporalns_worker_deployment_current` supports an optional Ramping Version.
* `temporalns_worker_deployment_version` supports `metadata`.

## 0.1.0

FEATURES:

* **New Resource:** `temporalns_schedule`
* **New Resource:** `temporalns_worker_deployment`
* **New Resource:** `temporalns_worker_deployment_version`, for AWS Lambda and Google Cloud Run Workers
* **New Resource:** `temporalns_worker_deployment_current`
