## 0.3.0

### Features

- Register an Amazon Bedrock AgentCore Runtime endpoint with `agent_core`.

### Behavior change

- New Worker Deployment Versions now wait up to five minutes for the first
  Task Queue to register. This applies to Lambda, Cloud Run, and AgentCore.
  Set `wait_for_task_queues = false` if a later step starts your Worker.
  Existing versions do not need to re-register when you upgrade.

### Fixes

- Retry AWS and Google Cloud access checks with fresh request IDs so Temporal
  can observe newly propagated IAM permissions.

## 0.2.0

### Features

- **Schedule Workflow options.** Set Workflow timeouts, a retry policy, memo,
  and search attributes on a Schedule. Terraform preserves settings managed
  elsewhere until you configure those fields.
- **Task Queue settings.** Manage rate limits and fairness weights with
  `temporalns_task_queue_config`.
- **Worker Version rollouts.** Ramp traffic to a new Build ID with
  `temporalns_worker_deployment_current`, look up routing with the
  `temporalns_worker_deployment` data source, and attach metadata to versions.
- **Search Attributes for self-hosted Temporal.** Register custom attributes
  with `temporalns_search_attribute`.

### Fixes

- A Schedule can use a search attribute created in the same apply. Terraform
  waits for the registration to reach Temporal's frontend cache.
- Elasticsearch-backed clusters support changing a search attribute from
  `Keyword` to `KeywordList` while retaining the existing field mapping.
- If creating a `temporalns_worker_deployment_current` fails to set the ramp,
  Terraform tries to restore the previous route when it made the promotion and
  the routing hasn't changed since. A failed ramp during an update keeps the
  new Current Version.

### Dependencies

- Update the Temporal API and Go SDK, gRPC, and protobuf. Group Go dependency
  updates into weekly Dependabot checks.

## 0.1.0

FEATURES:

* **New Resource:** `temporalns_schedule`
* **New Resource:** `temporalns_worker_deployment`
* **New Resource:** `temporalns_worker_deployment_version`, for AWS Lambda and Google Cloud Run Workers
* **New Resource:** `temporalns_worker_deployment_current`
