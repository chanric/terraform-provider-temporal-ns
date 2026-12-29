# Temporal Namespace Terraform provider

Use [`chanric/temporal-ns`](https://registry.terraform.io/providers/chanric/temporal-ns/0.2.0)
to manage Schedules and Worker Deployments in an existing Temporal Cloud or
self-hosted Namespace. To create Temporal Cloud Namespaces or manage users,
use the [Temporal Cloud provider](https://github.com/temporalio/terraform-provider-temporalcloud).

**Preview on main.** Amazon Bedrock AgentCore Runtime and the optional
Task Queue registration check require a [local build](#run-a-local-build)
until 0.3.0 is published. The installation examples use the stable 0.2.0 release.

## Choose an example

| Example | What you'll do |
| --- | --- |
| [Schedules](https://github.com/chanric/temporalns-examples/tree/main/terraform/schedules) | Create five paused Schedules with calendar, interval, and cron rules. |
| [AWS Lambda](https://github.com/chanric/temporalns-examples/tree/main/terraform/aws-lambda) | Deploy a versioned Lambda Worker and run a Workflow from a Schedule. |
| [Amazon Bedrock AgentCore](https://github.com/chanric/temporalns-examples/tree/main/terraform/aws-agentcore-full) | Deploy a Runtime, register the Worker, and run a scheduled Workflow. |
| [Google Cloud Run](https://github.com/chanric/temporalns-examples/tree/main/terraform/cloud-run) | Deploy a Worker Pool and roll out a new Build ID while a Schedule runs. |

## Use Pulumi with TypeScript

In an existing TypeScript project, run this from the directory containing
`Pulumi.yaml`. Pulumi downloads the provider and generates the SDK locally.
You can skip cloning this repository and installing Go or Terraform.

```bash
pulumi package add terraform-provider registry.terraform.io/chanric/temporal-ns 0.2.0
```

```typescript
import * as temporalNs from "@pulumi/temporal-ns";
```

[Create a Schedule in TypeScript or run the Pulumi examples](https://github.com/chanric/temporalns-examples/tree/main/pulumi).

## What the provider manages

The links below describe the current source tree. See the [published resource reference](https://registry.terraform.io/providers/chanric/temporal-ns/0.2.0/docs) for its available fields.

| Resource | Manages |
| --- | --- |
| [`temporalns_schedule`](docs/resources/schedule.md) | A Schedule that starts a Workflow. |
| [`temporalns_worker_deployment`](docs/resources/worker_deployment.md) | A Worker Deployment. |
| [`temporalns_worker_deployment_version`](docs/resources/worker_deployment_version.md) | A Build ID that runs on AWS Lambda, Amazon Bedrock AgentCore Runtime, or Google Cloud Run. |
| [`temporalns_worker_deployment_current`](docs/resources/worker_deployment_current.md) | Which Build IDs receive new Workflows. |
| [`temporalns_task_queue_config`](docs/resources/task_queue_config.md) | Rate limits and fairness weights for a Task Queue. |
| [`temporalns_search_attribute`](docs/resources/search_attribute.md) | A custom search attribute in self-hosted Temporal. |

The [`temporalns_worker_deployment`](docs/data-sources/worker_deployment.md)
data source looks up an existing Worker Deployment, its routing, and its
versions.

## Use the provider

Add this configuration to your Terraform project, replace the endpoint and
Namespace, then run `terraform init` to download the provider.

```hcl
terraform {
  required_providers {
    temporalns = {
      source  = "chanric/temporal-ns"
      version = "~> 0.2.0"
    }
  }
}

provider "temporalns" {
  endpoint  = "my-namespace.a1b2c.tmprl.cloud:7233"
  namespace = "my-namespace.a1b2c"
}
```

Supply an API key through the `TEMPORAL_API_KEY` environment variable or the
sensitive `api_key` input, which takes precedence. A non-empty key enables TLS.
For a local server without authentication, leave `TEMPORAL_API_KEY` unset or
set `api_key = ""`. Client certificates (mTLS) aren't supported.

## Schedule timing

Use the simple weekly fields `hour`, `minute`, and `days_of_week` together,
or choose any combination of the following:

- `intervals = ["15m", "1h/5m"]` runs every 15 minutes and on the hourly
  grid offset by five minutes. Intervals measure elapsed time from the Unix
  epoch, so the time zone does not affect them.
- `calendars_json = jsonencode([{ hour = [9, 17], day_of_week = [1, 2, 3, 4, 5] }])`
  runs at 9 a.m. and 5 p.m. on weekdays. Calendar objects accept integer
  lists for `second`, `minute`, `hour`, `day_of_month`, `month`, `year`, and
  `day_of_week` (Sunday is 0). Omitted hour, minute, and second default to
  zero. Other omitted fields match every value.
- `cron = ["0 9,17 * * MON-FRI"]` expresses the same weekday calendar in cron
  syntax. Set the time zone using `time_zone`. Temporal converts cron to
  calendar or interval rules, and the provider preserves the configured cron
  when the returned timing still matches.

[Temporal Schedule specification](https://docs.temporal.io/schedule#spec)

## Calendar exclusions and time bounds

`exclusions_json` skips times that match any of its calendars. It uses the
same fields and defaults as `calendars_json` and the Schedule's `time_zone`.
For example, this skips an 8 a.m. run on December 25 each year.

```hcl
exclusions_json = jsonencode([{ month = [12], day_of_month = [25], hour = [8] }])
start_at        = "2027-01-01T00:00:00Z"
end_at          = "2027-12-31T23:59:59Z"
```

The optional `start_at` and `end_at` are absolute, inclusive RFC 3339 bounds.
Temporal can automatically delete an expired Schedule. If it does and the
resource is still in configuration, Terraform plans to recreate it. Remove
the resource from configuration when the Schedule should stay retired.

## Time zone and overlap policy

`time_zone` defaults to `UTC`. Set `America/New_York` to interpret a calendar
hour as New York local time. `overlap_policy` defaults to `Skip`, which skips a
new run if an earlier one is active. `BufferOne` keeps one pending run and
`AllowAll` permits concurrent runs.

```bash
terraform apply -var='time_zone=America/New_York' -var='overlap_policy=BufferOne'
```

See [Temporal Schedule time zones and policies](https://docs.temporal.io/schedule#time-zones).

## Catch-up window and jitter

- `catchup_window = "10m"` lets Temporal start a missed action up to ten
  minutes late. Omit it to use Temporal's default. The minimum is ten seconds.
- `jitter = "2m"` adds up to two minutes of random delay to each scheduled
  action. Omit it or set it to `"0s"` to disable jitter.

Use Go duration strings such as `"30s"`, `"10m"`, or `"1h30m"`.

## Limit scheduled actions

Set `action_limit = 3` to give a Schedule a budget of three automatic
Workflow starts. Manual triggers and backfills work independently of this
budget. Temporal tracks the remaining actions. Routine Terraform applies
preserve that counter, so consuming the budget does not cause drift.

Changing `action_limit` sets a new budget for future automatic starts.
Removing a previously configured limit allows unlimited starts. Import
preserves the Schedule's existing budget until you configure a limit.

Temporal can automatically delete a Schedule after its budget runs out.
Terraform plans to recreate it if its configuration is still present.

## Pause and resume

- Set `paused = true` to pause the Schedule or `paused = false` to resume it.
  Applies reconcile the live pause state with this value, including after a
  pause or resume in Temporal.
- Omit `paused` to let Temporal and operators control the live pause state.
  Removing `paused` from configuration and applying preserves the current
  pause state. An imported Schedule starts with this behavior.
- Set `start_paused = true` to create a Schedule paused while leaving
  `paused` omitted. Changing `start_paused` only affects future creation.
  If both are set, `paused` takes precedence at creation.

## Workflow arguments

Set the optional `workflow_args_json` resource attribute to a JSON array. Each
element is one positional argument after the Workflow context. For example:

```hcl
workflow_args_json = jsonencode(["Ada", { count = 3 }])
```

Temporal stores the arguments on the Schedule action. Each scheduled or manually
triggered run receives the same values until the Schedule is updated. An update
changes inputs for future runs. A Workflow can still load changing data after it
starts. Omit this field or use `jsonencode([])` for a Workflow with no arguments.

The provider reads and writes standard Temporal JSON payloads. For import, it
also reads Temporal's null payloads. Terraform stores the configured values in
state, so use identifiers or references for data the Workflow should retrieve
at runtime.

## Workflow options

These optional fields apply to each Workflow the Schedule starts:

```hcl
workflow_execution_timeout = "24h"
workflow_run_timeout       = "1h"
workflow_retry_policy = {
  initial_interval = "10s"
  maximum_attempts = 3
}
workflow_memo_json              = jsonencode({ owner = "Ada" })
workflow_search_attributes_json = jsonencode({ Team = "billing" })
```

Omit a field to leave a value set outside Terraform alone. Removing a field that
Terraform managed clears it.

`search_attributes_json` labels the Schedule itself, so you can find it when
listing Schedules. Each search attribute must be registered in the
Namespace, which can happen in the same apply. Temporal can take a
few seconds to recognize a new name, or about a minute with Elasticsearch, so
Terraform waits up to 90 seconds. Use lists of strings for `KeywordList` and RFC 3339 text for
`Datetime`.

## Import an existing Schedule

Import uses the Schedule ID in the provider's configured Namespace. It supports
calendars and intervals with a start-Workflow action. Temporal stores a
canonical timing spec, so import represents an existing cron Schedule using
its returned calendar or interval. Use the imported state to write matching
Terraform configuration. Simple weekly calendars can be imported using the
existing `hour`, `minute`, and `days_of_week` fields.
Import doesn't manage `paused`, Workflow timeouts, the retry policy, the memo, or
search attributes until you configure them. Until then, Terraform leaves them alone.
Import writes time bounds in UTC and exclusions in canonical calendar JSON.

Save the [Schedule configuration](https://github.com/chanric/terraform-provider-temporal-ns/blob/v0.2.0/examples/schedule/main.tf)
as `main.tf` in an empty directory. With a fresh local Temporal server running,
run these commands in that directory.

```bash
unset TEMPORAL_API_KEY
terraform init
temporal schedule create --schedule-id weekday-demo \
  --workflow-id weekday-greeting --type Greeting --task-queue demo \
  --cron '0 8 * * 1-5'

terraform import temporalns_schedule.weekday weekday-demo
terraform plan -detailed-exitcode
```

Import should report success. The plan should exit with status `0` and report
`No changes`. To remove the disposable example Schedule, run `terraform destroy`.

## AWS Lambda Worker Deployment Version

Use `temporalns_worker_deployment` to create a Worker Deployment in the
provider's Namespace. Reference its name from
`temporalns_worker_deployment_version` so Terraform creates the parent before
registering the Lambda version. Omit the name to generate
`worker_deployment_` followed by six characters. Terraform stores the name in
state. Pass that same name to the Worker's configuration before publishing the
Lambda, and use the same Build ID in the Worker and its version resource.
The version resource manages one scaling group named `default` with the AWS
Lambda compute provider.

```hcl
resource "temporalns_worker_deployment" "worker" {}

resource "temporalns_worker_deployment_version" "worker" {
  deployment_name = temporalns_worker_deployment.worker.name
  build_id        = "build-1"

  scaling_group = {
    lambda_function_arn = aws_lambda_function.worker.qualified_arn
    invocation_role_arn = module.temporal_invocation.role_arn
    external_id         = var.temporal_external_id
    scale_up_cooloff_ms = 150
  }
}
```

Omit `scale_up_cooloff_ms` or `scale_up_backlog_threshold` to use the server
defaults. Changing either updates the scaling group in place. Import a
Deployment by name and a version by `deployment_name/build_id`.

```bash
terraform import temporalns_worker_deployment.worker billing
terraform import temporalns_worker_deployment_version.worker billing/build-1
```

Set `metadata = { commit = "abc123" }` to attach text values to a version.
Terraform manages only the keys you list.

### Wait for the first Task Queue

For Lambda, Cloud Run, or AgentCore, set `wait_for_task_queues = true` to
wait up to five minutes for the version to register at least one Task Queue.
The check runs on creation and when you turn it on. Omitting it keeps the
original behavior. Reference the version's Build ID from the Current resource
so Terraform waits before promoting it.

A Worker can scale to zero after registration. Run a test Workflow to verify
that the intended queue and Worker can process tasks. If registration times
out, check the logs, credentials, Deployment name, and Build ID. Fix the
Worker and review the next plan. Terraform can propose replacing a version
whose creation failed.

## Amazon Bedrock AgentCore Worker Deployment Version

[Register an existing endpoint](https://github.com/chanric/temporalns-examples/tree/main/terraform/aws-agentcore)
or [deploy the Runtime, Worker, and Schedule together](https://github.com/chanric/temporalns-examples/tree/main/terraform/aws-agentcore-full).

Use `agent_core` to register a Runtime endpoint for one Build ID. Configure the
Worker with the same Deployment name and Build ID. Give Temporal the endpoint
ARN ending in `/runtime-endpoint/<name>`, the IAM role it can assume to invoke
that endpoint, and the External ID from the role's trust policy.
The role needs `bedrock-agentcore:GetAgentRuntimeEndpoint` and
`bedrock-agentcore:InvokeAgentRuntime`. Wait for the endpoint to reach `READY`
before applying, because Temporal invokes it during registration.

```hcl
resource "temporalns_worker_deployment_version" "agent_core" {
  deployment_name      = "assistant"
  build_id             = "build-1"
  wait_for_task_queues = true

  agent_core = {
    endpoint_arn        = "arn:aws:bedrock-agentcore:us-west-2:111122223333:runtime/assistant-a1b2c3d4e5/runtime-endpoint/build_1"
    invocation_role_arn = "arn:aws:iam::111122223333:role/temporal-invocation"
    external_id         = "my-external-id"
  }
}
```

Temporal Cloud requires pre-release access for AgentCore. Self-hosted
Temporal requires the Worker Controller and the `aws-agentcore` compute
provider. [AgentCore deployment guide](https://docs.temporal.io/production-deployment/worker-deployments/serverless-workers/agentcore)

## Google Cloud Run Worker Deployment Version

Use `cloud_run` on the same Worker Deployment Version resource to register an
existing Cloud Run Worker Pool. The pool belongs to one Build ID. The invoker
service account is the Google identity Temporal impersonates to read and
resize the pool.

```hcl
resource "temporalns_worker_deployment_version" "cloud_run" {
  deployment_name = temporalns_worker_deployment.worker.name
  build_id        = "build-1"

  cloud_run = {
    project_id              = google_cloud_run_v2_worker_pool.worker.project
    region                  = google_cloud_run_v2_worker_pool.worker.location
    worker_pool             = google_cloud_run_v2_worker_pool.worker.name
    invoker_service_account = google_service_account.invoker.email
    min_instances           = 0
    max_instances           = 1
    initial_instances       = 0
  }
}
```

Omitted scaling fields use Temporal's defaults. Terraform manages the scaling
settings on the Temporal version. Temporal manages the live instance count in
Cloud Run.

[Temporal Cloud Run deployment guide](https://docs.temporal.io/production-deployment/worker-deployments/serverless-workers/cloud-run)

## Manage the Current Version

Use one `temporalns_worker_deployment_current` resource per Deployment to
manage which Build ID receives new Workflows. Reference the registered
version so Terraform sets the route after registration and clears it before
deleting the version.

```hcl
resource "temporalns_worker_deployment_current" "worker" {
  deployment_name  = temporalns_worker_deployment_version.worker.deployment_name
  build_id         = temporalns_worker_deployment_version.worker.build_id
  allow_no_pollers = true
}
```

Set `allow_no_pollers` for Serverless Workers that can start from zero. When the
Current Version is serving work, promotion waits up to five minutes for the new
version's Workers to poll the same Task Queues. Import an existing Current
route by the Deployment name. Removing the routing resource clears the Current
Version. Temporal still requires pinned Workflows to drain and pollers to stop
before it deletes their version.

### Ramp a new version

Add `ramping` to send a share of new Workflows to a second version:

```hcl
resource "temporalns_worker_deployment_current" "worker" {
  deployment_name = "billing"
  build_id        = "build-1"

  ramping = {
    build_id   = "build-2"
    percentage = 10
  }
}
```

To promote the version, set the top-level `build_id` to `build-2` and remove
`ramping`. To stop the ramp, remove `ramping` on its own. If you never set
`ramping`, Terraform leaves ramps set elsewhere alone.

## Task Queue configuration

Use one `temporalns_task_queue_config` resource per Task Queue and task type:

```hcl
resource "temporalns_task_queue_config" "billing" {
  task_queue                = "billing"
  task_queue_type           = "Activity"
  queue_rate_limit          = 100
  fairness_key_rate_limit   = 10
  fairness_weight_overrides = { enterprise = 5 }
}
```

`queue_rate_limit` overrides the limit set by Workers. The resource manages
every setting on that Task Queue and type, so applying it removes any setting
you omit. If the Task Queue already has settings, import it first. Workflow Task Queues accept only `fairness_weight_overrides`. Import
with the type first, such as `Activity/billing`.

## Search attributes

`temporalns_search_attribute` registers a custom search attribute in
self-hosted Temporal. For Temporal Cloud, use
[`temporalcloud_namespace_search_attribute`](https://registry.terraform.io/providers/temporalio/temporalcloud/latest/docs/resources/namespace_search_attribute).
Changing the type replaces the search attribute. Elasticsearch only
supports changing `Keyword` to `KeywordList`. For other changes, add a search attribute with a new name instead. With Elasticsearch, search
attributes can be shared by the whole cluster, so removing one can affect other
Namespaces.

## Run a local build

Start a dev server with `temporal server start-dev`. From the repo root,
build the binary and configure Terraform to load it:

```bash
mkdir -p bin
go build -o bin/terraform-provider-temporal-ns .
export TF_CLI_CONFIG_FILE="$PWD/bin/dev.tfrc"
cat > "$TF_CLI_CONFIG_FILE" <<EOF_CONFIG
provider_installation {
  dev_overrides {
    "chanric/temporal-ns" = "$PWD/bin"
  }
  direct {}
}
EOF_CONFIG
cd examples/schedule
terraform apply
temporal schedule describe --schedule-id weekday-demo
terraform destroy
```

After destroy, describing `weekday-demo` should report that it is missing.

Terraform uses the local binary through `dev_overrides`, so skip
`terraform init` for this example.

## Integration tests

With Go, Terraform, and the Temporal CLI installed, run from the repo root:

```bash
go test -tags=integration ./integration -count=1 -v
```

The suite builds the provider, launches a local Temporal dev server on a
temporary port, and runs Terraform with temporary local state. It checks
create, drift after an external edit or delete, destroy, and import of a
Schedule created directly through the Temporal SDK. Import must leave the
following plan empty. It also covers Task Queue settings, search attributes,
and ramping. Tests for Worker Deployment Versions use a fake Workflow Service
because Temporal checks access to the real Lambda or Cloud Run Worker.

Set `TF_ACC_TERRAFORM_PATH` or `TEMPORAL_CLI_PATH` if the respective binary
is outside your PATH or you want to pin a specific version.

A separate test runs search attributes against Temporal with Elasticsearch in
Docker. Pull its images first. It removes the containers it starts.

```bash
for image in temporalio/server:1.33.0 temporalio/admin-tools:1.33.0 elasticsearch:8.5.0 postgres:13.5; do docker pull "$image"; done
go test -tags=elasticsearch ./integration -count=1 -timeout=30m -v
```

## License

[MPL-2.0](LICENSE)
