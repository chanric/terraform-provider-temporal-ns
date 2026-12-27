//go:build integration

package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const providerConfig = `
terraform {
  required_providers {
    temporalns = { source = "chanric/temporal-ns" }
  }
}
provider "temporalns" {
  endpoint  = "localhost:7233"
  namespace = "default"
}
`

func TestNamespaceResources(t *testing.T) {
	terraformBinary := findBinary(t, "TF_ACC_TERRAFORM_PATH", "terraform")
	temporalBinary := findBinary(t, "TEMPORAL_CLI_PATH", "temporal")
	temporalAddress, temporalClient := startTemporal(t, temporalBinary)
	cliConfigPath := buildTerraformProvider(t)
	configure := func(t *testing.T, config string) func(int, ...string) string {
		return configureTerraform(t, terraformBinary, cliConfigPath, providerConfig+config, temporalAddress, "")
	}

	t.Run("TaskQueueConfig", func(t *testing.T) {
		runTerraform := configure(t, `
variable "queue_rate_limit" {
  type    = number
  default = null
}
variable "weights" {
  type    = map(number)
  default = null
}
variable "type" {
  type    = string
  default = "Activity"
}
resource "temporalns_task_queue_config" "test" {
  task_queue                = "team/billing"
  task_queue_type           = var.type
  queue_rate_limit          = var.queue_rate_limit
  fairness_key_rate_limit   = var.type == "Workflow" ? null : 0.1
  fairness_weight_overrides = var.weights
}
`)
		describe := func() *taskqueuepb.TaskQueueConfig {
			t.Helper()
			response, err := temporalClient.WorkflowService().DescribeTaskQueue(t.Context(), &workflowservice.DescribeTaskQueueRequest{
				Namespace: "default", TaskQueue: &taskqueuepb.TaskQueue{Name: "team/billing"},
				TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, ReportConfig: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			return response.GetConfig()
		}
		full := []string{"-var=queue_rate_limit=12.3", `-var=weights={"gold"=2.7,"free"=0.1}`}

		output := runTerraform(1, "plan", "-var=type=Workflow", "-var=queue_rate_limit=1")
		if !strings.Contains(output, "doesn't allow rate limits on Workflow Task Queues") {
			t.Fatalf("expected a validation error:\n%s", output)
		}

		setExternalLimit := func(limit *taskqueuepb.RateLimit) {
			t.Helper()
			_, err := temporalClient.WorkflowService().UpdateTaskQueueConfig(t.Context(), &workflowservice.UpdateTaskQueueConfigRequest{
				Namespace: "default", TaskQueue: "team/billing", TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
				UpdateQueueRateLimit: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{RateLimit: limit},
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		setExternalLimit(&taskqueuepb.RateLimit{RequestsPerSecond: 0})
		output = runTerraform(1, append([]string{"apply", "-auto-approve"}, full...)...)
		if !strings.Contains(output, "already configured") || describe().GetQueueRateLimit().GetRateLimit() == nil {
			t.Fatalf("expected create to keep the existing rate limit:\n%s", output)
		}
		setExternalLimit(nil)

		runTerraform(0, append([]string{"apply", "-auto-approve"}, full...)...)
		runTerraform(0, append([]string{"plan", "-detailed-exitcode"}, full...)...)
		config := describe()
		if config.GetQueueRateLimit().GetRateLimit().GetRequestsPerSecond() != 12.3 ||
			config.GetFairnessKeysRateLimitDefault().GetRateLimit().GetRequestsPerSecond() != 0.1 ||
			len(config.GetFairnessWeightOverrides()) != 2 || config.GetFairnessWeightOverrides()["gold"] != 2.7 {
			t.Fatalf("unexpected Task Queue configuration: %v", config)
		}

		_, err := temporalClient.WorkflowService().UpdateTaskQueueConfig(t.Context(), &workflowservice.UpdateTaskQueueConfigRequest{
			Namespace: "default", TaskQueue: "team/billing", TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			UpdateQueueRateLimit: &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
				RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 99},
			},
			SetFairnessWeightOverrides: map[string]float32{"external": 5},
		})
		if err != nil {
			t.Fatal(err)
		}
		plan := runTerraform(2, append([]string{"plan", "-detailed-exitcode"}, full...)...)
		if !strings.Contains(plan, "99 -> 12.3") || !strings.Contains(plan, "external") {
			t.Fatalf("expected detected Task Queue drift:\n%s", plan)
		}

		runTerraform(0, "state", "rm", "temporalns_task_queue_config.test")
		runTerraform(0, append([]string{"import"}, append(full, "temporalns_task_queue_config.test", "Activity/team/billing")...)...)
		runTerraform(0, append([]string{"apply", "-auto-approve"}, full...)...)
		if weights := describe().GetFairnessWeightOverrides(); len(weights) != 2 {
			t.Fatalf("expected Terraform to remove the external weight, got %v", weights)
		}

		// Zero stops dispatch, so it must differ from having no limit.
		runTerraform(0, "apply", "-auto-approve", "-var=queue_rate_limit=0")
		runTerraform(0, "plan", "-detailed-exitcode", "-var=queue_rate_limit=0")
		if config = describe(); config.GetQueueRateLimit().GetRateLimit() == nil || len(config.GetFairnessWeightOverrides()) != 0 {
			t.Fatalf("expected a zero rate limit and no weights, got %v", config)
		}
		runTerraform(0, "apply", "-auto-approve")
		runTerraform(0, "plan", "-detailed-exitcode")
		if config = describe(); config.GetQueueRateLimit().GetRateLimit() != nil {
			t.Fatalf("expected no queue rate limit, got %v", config)
		}
		runTerraform(0, "destroy", "-auto-approve")
		if config = describe(); config.GetFairnessKeysRateLimitDefault().GetRateLimit() != nil {
			t.Fatalf("expected destroy to clear the configuration, got %v", config)
		}
	})

	t.Run("SearchAttribute", func(t *testing.T) {
		runTerraform := configure(t, `
variable "type" {
  type    = string
  default = "Keyword"
}
resource "temporalns_search_attribute" "test" {
  name = "IntegrationTeam"
  type = var.type
}
`)
		registeredType := func() enumspb.IndexedValueType {
			t.Helper()
			response, err := temporalClient.OperatorService().ListSearchAttributes(t.Context(), &operatorservice.ListSearchAttributesRequest{Namespace: "default"})
			if err != nil {
				t.Fatal(err)
			}
			return response.GetCustomAttributes()["IntegrationTeam"]
		}
		runTerraform(1, "plan", "-var=type=keyword")
		runTerraform(0, "apply", "-auto-approve")
		runTerraform(0, "plan", "-detailed-exitcode")

		runTerraform(0, "state", "rm", "temporalns_search_attribute.test")
		output := runTerraform(1, "apply", "-auto-approve", "-var=type=Int")
		if !strings.Contains(output, "already registered with type Keyword") {
			t.Fatalf("expected the existing search attribute to be reported:\n%s", output)
		}
		runTerraform(0, "import", "temporalns_search_attribute.test", "IntegrationTeam")
		runTerraform(0, "plan", "-detailed-exitcode")

		runTerraform(0, "apply", "-auto-approve", "-var=type=KeywordList")
		runTerraform(0, "plan", "-detailed-exitcode", "-var=type=KeywordList")
		if got := registeredType(); got != enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST {
			t.Fatalf("expected KeywordList after replacement, got %s", got)
		}
		runTerraform(0, "destroy", "-auto-approve", "-var=type=KeywordList")
		if got := registeredType(); got != enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED {
			t.Fatalf("expected the search attribute to be removed, got %s", got)
		}
	})

	t.Run("ScheduleWorkflowOptions", func(t *testing.T) {
		const attributes = `
resource "temporalns_search_attribute" "test" {
  for_each = {
    OptBool = "Bool", OptDatetime = "Datetime", OptDouble = "Double", OptInt = "Int"
    OptKeyword = "Keyword", OptList = "KeywordList", OptText = "Text"
  }
  name = each.key
  type = each.value
}
resource "temporalns_schedule" "test" {
  depends_on    = [temporalns_search_attribute.test]
  schedule_id   = "integration-options"
  workflow_id   = "integration-options"
  workflow_type = "Greeting"
  task_queue    = var.task_queue
  intervals     = ["24h"]
`
		workflowWorker := worker.New(temporalClient, "integration-options", worker.Options{})
		workflowWorker.RegisterWorkflowWithOptions(func(ctx workflow.Context) (string, error) {
			attributes := workflow.GetTypedSearchAttributes(ctx)
			datetime, _ := attributes.GetTime(temporal.NewSearchAttributeKeyTime("OptDatetime"))
			double, _ := attributes.GetFloat64(temporal.NewSearchAttributeKeyFloat64("OptDouble"))
			text, _ := attributes.GetString(temporal.NewSearchAttributeKeyString("OptText"))
			integer, _ := attributes.GetInt64(temporal.NewSearchAttributeKeyInt64("OptInt"))
			return fmt.Sprintf("%s %g %s %d", datetime.UTC().Format(time.RFC3339), double, text, integer), nil
		}, workflow.RegisterOptions{Name: "Greeting"})
		if err := workflowWorker.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(workflowWorker.Stop)
		runTerraform := configure(t, `
variable "configured" {
  type    = bool
  default = true
}
variable "task_queue" {
  type    = string
  default = "integration-options"
}
variable "retry_policy" {
  type    = any
  default = {}
}
locals {
  attributes = jsonencode({
    OptBool = true, OptDatetime = "2027-01-02T03:04:05Z", OptDouble = 2, OptInt = 7
    OptKeyword = "billing", OptList = ["a", "b"], OptText = "hello world"
  })
}
`+attributes+`
  search_attributes_json          = var.configured ? local.attributes : null
  workflow_search_attributes_json = var.configured ? local.attributes : null
  workflow_memo_json              = var.configured ? jsonencode({ owner = "Ada", nested = { count = 3 }, none = null }) : null
  workflow_execution_timeout      = var.configured ? "24h" : null
  workflow_run_timeout            = var.configured ? "1h" : null
  workflow_task_timeout           = var.configured ? "20s" : null
  workflow_retry_policy           = var.configured ? var.retry_policy : null
}
`)
		scheduleHandle := temporalClient.ScheduleClient().GetHandle(t.Context(), "integration-options")
		describe := func() (*client.ScheduleDescription, *client.ScheduleWorkflowAction) {
			t.Helper()
			description, err := scheduleHandle.Describe(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			workflowAction, ok := description.Schedule.Action.(*client.ScheduleWorkflowAction)
			if !ok {
				t.Fatalf("unexpected Schedule action %T", description.Schedule.Action)
			}
			return description, workflowAction
		}
		const retryPolicy = `-var=retry_policy={"initial_interval"="5s","maximum_attempts"=3,"non_retryable_error_types"=["Invalid"]}`

		runTerraform(0, "apply", "-auto-approve")
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "apply", "-auto-approve", retryPolicy)
		runTerraform(0, "plan", "-detailed-exitcode", retryPolicy)
		description, action := describe()
		if len(description.SearchAttributes.GetIndexedFields()) != 7 {
			t.Fatalf("unexpected Schedule settings: policy %+v, search attributes %v", description.Schedule.Policy, description.SearchAttributes)
		}
		if action.WorkflowExecutionTimeout != 24*time.Hour || action.WorkflowRunTimeout != time.Hour || action.WorkflowTaskTimeout != 20*time.Second ||
			len(action.Memo) != 3 || action.RetryPolicy.InitialInterval != 5*time.Second || action.RetryPolicy.MaximumAttempts != 3 {
			t.Fatalf("unexpected Workflow options: %+v, retry policy %+v", action, action.RetryPolicy)
		}

		if err := scheduleHandle.Trigger(t.Context(), client.ScheduleTriggerOptions{}); err != nil {
			t.Fatal(err)
		}
		query := `OptKeyword = "billing" AND OptInt = 7 AND OptDouble = 2 AND OptBool = true AND OptDatetime >= "2027-01-02T03:04:05Z" AND OptDatetime < "2027-01-02T03:04:06Z" AND OptList = "b" AND OptText = "hello"`
		deadline := time.Now().Add(20 * time.Second)
		for {
			workflows, err := temporalClient.ListWorkflow(t.Context(), &workflowservice.ListWorkflowExecutionsRequest{Query: query})
			if err == nil && len(workflows.GetExecutions()) == 1 {
				var values string
				run := temporalClient.GetWorkflow(t.Context(), workflows.GetExecutions()[0].GetExecution().GetWorkflowId(), "")
				if err := run.Get(t.Context(), &values); err != nil || values != "2027-01-02T03:04:05Z 2 hello world 7" {
					t.Fatalf("unexpected typed search attributes in the Workflow: %q, %v", values, err)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected search attributes to find the started Workflow, got %v, %v", workflows, err)
			}
			time.Sleep(200 * time.Millisecond)
		}

		if err := scheduleHandle.Update(t.Context(), client.ScheduleUpdateOptions{
			DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
				schedule := input.Description.Schedule
				workflowAction, ok := schedule.Action.(*client.ScheduleWorkflowAction)
				if !ok {
					return nil, fmt.Errorf("unexpected Schedule action %T", schedule.Action)
				}
				schedule.Policy.PauseOnFailure = true
				workflowAction.WorkflowRunTimeout = 2 * time.Hour
				workflowAction.Memo = map[string]any{"owner": "Grace"}
				searchAttributes := temporal.NewSearchAttributes(temporal.NewSearchAttributeKeyKeyword("OptKeyword").ValueSet("external"))
				return &client.ScheduleUpdate{Schedule: &schedule, TypedSearchAttributes: &searchAttributes}, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		plan := runTerraform(2, "plan", "-detailed-exitcode", retryPolicy)
		for _, expected := range []string{"2h", "Grace", "external"} {
			if !strings.Contains(plan, expected) {
				t.Fatalf("expected drift to show %q:\n%s", expected, plan)
			}
		}
		runTerraform(0, "apply", "-auto-approve", retryPolicy)

		runTerraform(0, "state", "rm", "temporalns_schedule.test")
		runTerraform(0, "import", retryPolicy, "temporalns_schedule.test", "integration-options")
		runTerraform(0, "plan", "-detailed-exitcode", "-var=configured=false")
		runTerraform(0, "apply", "-auto-approve", retryPolicy)
		runTerraform(0, "plan", "-detailed-exitcode", retryPolicy)

		runTerraform(0, "apply", "-auto-approve", "-var=configured=false")
		runTerraform(0, "plan", "-detailed-exitcode", "-var=configured=false")
		description, action = describe()
		if !description.Schedule.Policy.PauseOnFailure {
			t.Fatal("expected Terraform to preserve pause on failure set outside it")
		}
		if len(description.SearchAttributes.GetIndexedFields()) != 0 ||
			len(action.Memo) != 0 || action.TypedSearchAttributes.Size() != 0 || action.RetryPolicy != nil || action.WorkflowRunTimeout != 0 {
			t.Fatalf("expected removed settings to be cleared, got %+v and %+v", description, action)
		}

		// Options set outside Terraform stay when the configuration omits them, even a memo Terraform can't read.
		if err := scheduleHandle.Update(t.Context(), client.ScheduleUpdateOptions{
			DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
				schedule := input.Description.Schedule
				workflowAction, ok := schedule.Action.(*client.ScheduleWorkflowAction)
				if !ok {
					return nil, fmt.Errorf("unexpected Schedule action %T", schedule.Action)
				}
				workflowAction.WorkflowRunTimeout = 3 * time.Hour
				workflowAction.RetryPolicy = &temporal.RetryPolicy{MaximumAttempts: 4}
				workflowAction.Memo = map[string]any{"binary": &commonpb.Payload{
					Metadata: map[string][]byte{"encoding": []byte("binary/plain")}, Data: []byte{1, 2},
				}}
				searchAttributes := temporal.NewSearchAttributes(temporal.NewSearchAttributeKeyKeyword("OptKeyword").ValueSet("external"))
				workflowAction.TypedSearchAttributes = searchAttributes
				return &client.ScheduleUpdate{Schedule: &schedule, TypedSearchAttributes: &searchAttributes}, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		runTerraform(0, "plan", "-detailed-exitcode", "-var=configured=false")
		runTerraform(0, "apply", "-auto-approve", "-var=configured=false", "-var=task_queue=other")
		description, action = describe()
		if action.TaskQueue != "other" || action.WorkflowRunTimeout != 3*time.Hour || action.RetryPolicy.MaximumAttempts != 4 ||
			len(action.Memo) != 1 || action.TypedSearchAttributes.Size() != 1 || len(description.SearchAttributes.GetIndexedFields()) != 1 {
			t.Fatalf("expected external settings to be preserved, got %+v and %+v", description, action)
		}
		runTerraform(0, "state", "rm", "temporalns_schedule.test")
		runTerraform(0, "import", "-var=configured=false", "temporalns_schedule.test", "integration-options")
		runTerraform(0, "plan", "-detailed-exitcode", "-var=configured=false", "-var=task_queue=other")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("ScheduleWithNewSearchAttribute", func(t *testing.T) {
		runTerraform := configure(t, `
variable "names" { type = set(string) }
resource "temporalns_search_attribute" "test" {
  for_each = var.names
  name     = each.key
  type     = "Keyword"
}
resource "temporalns_schedule" "test" {
  schedule_id                     = "integration-new-attribute"
  workflow_id                     = "integration-new-attribute"
  workflow_type                   = "Greeting"
  task_queue                      = "integration-new-attribute"
  cron                            = ["0 9 * * *"]
  search_attributes_json          = jsonencode({ for name, attribute in temporalns_search_attribute.test : name => "a" })
  # Temporal accepts a one-item list for a Keyword attribute.
  workflow_search_attributes_json = jsonencode({ for name, attribute in temporalns_search_attribute.test : name => ["b"] })
}
`)
		// The first apply creates the Schedule and the second updates it, each with an attribute added in the same apply.
		for _, names := range []string{`-var=names=["NewOne"]`, `-var=names=["NewOne","NewTwo"]`} {
			runTerraform(0, "apply", "-auto-approve", names)
			runTerraform(0, "plan", "-detailed-exitcode", names)
		}
		runTerraform(0, "destroy", "-auto-approve", `-var=names=["NewOne","NewTwo"]`)
	})

	t.Run("WorkerDeploymentRamping", func(t *testing.T) {
		const deploymentName = "integration-ramping"
		service := temporalClient.WorkflowService()
		if _, err := service.CreateWorkerDeployment(t.Context(), &workflowservice.CreateWorkerDeploymentRequest{
			Namespace: "default", DeploymentName: deploymentName, RequestId: "deployment",
		}); err != nil {
			t.Fatal(err)
		}
		for _, buildID := range []string{"build-1", "build-2", "build-3"} {
			if _, err := service.CreateWorkerDeploymentVersion(t.Context(), &workflowservice.CreateWorkerDeploymentVersionRequest{
				Namespace: "default", RequestId: buildID,
				DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: deploymentName, BuildId: buildID},
			}); err != nil {
				t.Fatal(err)
			}
		}
		runTerraform := configure(t, `
variable "current" { type = string }
variable "ramping" {
  type    = object({ build_id = string, percentage = number })
  default = null
}
resource "temporalns_worker_deployment_current" "test" {
  deployment_name  = "integration-ramping"
  build_id         = var.current
  allow_no_pollers = true
  ramping          = var.ramping
}
data "temporalns_worker_deployment" "test" {
  name       = "integration-ramping"
  depends_on = [temporalns_worker_deployment_current.test]
}
output "routing" {
  value = join(",", [
    coalesce(data.temporalns_worker_deployment.test.current_build_id, "none"),
    coalesce(data.temporalns_worker_deployment.test.ramping_build_id, "none"),
    coalesce(data.temporalns_worker_deployment.test.ramping_percentage, -1),
    length(data.temporalns_worker_deployment.test.versions),
  ])
}
`)
		apply := func(expectedRouting string, variables ...string) {
			t.Helper()
			runTerraform(0, append([]string{"apply", "-auto-approve"}, variables...)...)
			runTerraform(0, append([]string{"plan", "-detailed-exitcode"}, variables...)...)
			if routing := strings.TrimSpace(runTerraform(0, "output", "-raw", "routing")); routing != expectedRouting {
				t.Fatalf("got routing %q, want %q", routing, expectedRouting)
			}
		}
		setRamp := func(buildID string, percentage float32) {
			t.Helper()
			if _, err := service.SetWorkerDeploymentRampingVersion(t.Context(), &workflowservice.SetWorkerDeploymentRampingVersionRequest{
				Namespace: "default", DeploymentName: deploymentName, BuildId: buildID, Percentage: percentage, AllowNoPollers: true,
			}); err != nil {
				t.Fatal(err)
			}
		}
		const current1, current2 = "-var=current=build-1", "-var=current=build-2"
		routing := func() *deploymentpb.RoutingConfig {
			t.Helper()
			deployment, err := service.DescribeWorkerDeployment(t.Context(), &workflowservice.DescribeWorkerDeploymentRequest{
				Namespace: "default", DeploymentName: deploymentName,
			})
			if err != nil {
				t.Fatal(err)
			}
			return deployment.GetWorkerDeploymentInfo().GetRoutingConfig()
		}
		setCurrent := func(buildID string) {
			t.Helper()
			if _, err := service.SetWorkerDeploymentCurrentVersion(t.Context(), &workflowservice.SetWorkerDeploymentCurrentVersionRequest{
				Namespace: "default", DeploymentName: deploymentName, BuildId: buildID, AllowNoPollers: true,
			}); err != nil {
				t.Fatal(err)
			}
		}

		// A failed ramp during create restores the earlier route, because Terraform doesn't track the new one.
		setCurrent("build-3")
		setRamp("build-1", 15)
		tooLong := strings.Repeat("x", 2000)
		runTerraform(1, "apply", "-auto-approve", current1, `-var=ramping={"build_id"="`+tooLong+`","percentage"=5}`)
		if restored := routing(); restored.GetCurrentDeploymentVersion().GetBuildId() != "build-3" ||
			restored.GetRampingDeploymentVersion().GetBuildId() != "build-1" || restored.GetRampingVersionPercentage() != 15 {
			t.Fatalf("expected the earlier route to be restored, got %v", restored)
		}
		setRamp("", 0)

		runTerraform(1, "plan", current1, `-var=ramping={"build_id"="build-1","percentage"=5}`)
		runTerraform(1, "plan", current1, `-var=ramping={"build_id"="build-2","percentage"=101}`)
		apply("build-1,build-2,12.3,3", current1, `-var=ramping={"build_id"="build-2","percentage"=12.3}`)
		apply("build-1,build-2,50,3", current1, `-var=ramping={"build_id"="build-2","percentage"=50}`)
		setRamp("build-3", 20)
		plan := runTerraform(2, "plan", "-detailed-exitcode", current1, `-var=ramping={"build_id"="build-2","percentage"=50}`)
		if !strings.Contains(plan, "20 -> 50") {
			t.Fatalf("expected ramp drift:\n%s", plan)
		}
		apply("build-1,build-2,50,3", current1, `-var=ramping={"build_id"="build-2","percentage"=50}`)
		apply("build-2,none,-1,3", current2)
		apply("build-1,build-2,10,3", current1, `-var=ramping={"build_id"="build-2","percentage"=10}`)
		// Promotes the Ramping Version and starts the next ramp in one apply.
		apply("build-2,build-3,10,3", current2, `-var=ramping={"build_id"="build-3","percentage"=10}`)
		apply("build-2,none,-1,3", current2)

		// Without a ramping block, a ramp set outside Terraform stays.
		setRamp("build-3", 20)
		if plan := runTerraform(0, "plan", current2); !strings.Contains(plan, "without changing any real infrastructure") {
			t.Fatalf("expected the external ramp to be left alone:\n%s", plan)
		}
		apply("build-2,build-3,20,3", current2)

		apply("build-2,build-3,30,3", current2, `-var=ramping={"build_id"="build-3","percentage"=30}`)

		// A managed ramp stays tracked after the Current Version is cleared, so destroy still stops it.
		setCurrent("")
		runTerraform(2, "plan", "-detailed-exitcode", current2, `-var=ramping={"build_id"="build-3","percentage"=30}`)
		runTerraform(0, "destroy", "-auto-approve", current2)
		if cleared := routing(); cleared.GetCurrentDeploymentVersion() != nil || cleared.GetRampingDeploymentVersion() != nil {
			t.Fatalf("expected destroy to clear routing, got %v", cleared)
		}

		// A ramp to unversioned Workers has a percentage but no Build ID.
		setCurrent("build-1")
		setRamp("", 25)
		apply("build-1,none,25,3", current1)
		runTerraform(0, "destroy", "-auto-approve", current1)
	})
}

func TestUnknownProviderEndpoint(t *testing.T) {
	terraformBinary := findBinary(t, "TF_ACC_TERRAFORM_PATH", "terraform")
	runTerraform := configureTerraform(t, terraformBinary, buildTerraformProvider(t), strings.Replace(providerConfig,
		`"localhost:7233"`, "terraform_data.endpoint.output", 1)+`
resource "terraform_data" "endpoint" { input = "127.0.0.1:1" }
resource "temporalns_worker_deployment" "test" {}
data "temporalns_worker_deployment" "test" { name = "existing" }
`, "", "")
	if output := runTerraform(1, "plan"); !strings.Contains(output, "must be known before") || strings.Contains(output, "panic") {
		t.Fatalf("expected an error about the unknown endpoint:\n%s", output)
	}
}

// checkVersionMetadata compares the fake service's metadata with the expected text values.
func checkVersionMetadata(t *testing.T, service *deploymentVersionTestService, expected map[string]string) {
	t.Helper()
	service.mu.Lock()
	defer service.mu.Unlock()
	if len(service.metadata) != len(expected) {
		t.Fatalf("got metadata %v, want %v", service.metadata, expected)
	}
	for key, want := range expected {
		var got string
		if err := converter.GetDefaultDataConverter().FromPayload(service.metadata[key], &got); err != nil || got != want {
			t.Fatalf("metadata %q = %q (%v), want %q", key, got, err, want)
		}
	}
}
