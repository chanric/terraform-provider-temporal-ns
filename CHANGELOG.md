## Unreleased

FEATURES:

* **New Resource:** `temporalns_task_queue_config`
* **New Resource:** `temporalns_search_attribute`, for self-hosted Temporal
* **New Data Source:** `temporalns_worker_deployment`
* `temporalns_worker_deployment_current` supports an optional Ramping Version.
* `temporalns_worker_deployment_version` supports `metadata`.
* `temporalns_schedule` supports Workflow timeouts, a retry policy, a memo, and search attributes. Values set outside Terraform stay unless you configure the field.
* `temporalns_worker_deployment_version` supports Amazon Bedrock AgentCore Runtime endpoints.

BUG FIXES:

* Retries after an AWS or Google Cloud access denial check access again. Previously Temporal could return the first denial for every retry.

## 0.1.0

FEATURES:

* **New Resource:** `temporalns_schedule`
* **New Resource:** `temporalns_worker_deployment`
* **New Resource:** `temporalns_worker_deployment_version`, for AWS Lambda and Google Cloud Run Workers
* **New Resource:** `temporalns_worker_deployment_current`
