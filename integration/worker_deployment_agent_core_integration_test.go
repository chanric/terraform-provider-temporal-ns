//go:build integration

package integration

import (
	"maps"
	"net"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
)

func TestAgentCoreWorkerDeploymentVersion(t *testing.T) {
	terraformBinary := findBinary(t, "TF_ACC_TERRAFORM_PATH", "terraform")
	cliConfigPath := buildTerraformProvider(t)
	workflowService := &deploymentVersionTestService{
		taskQueueReadyOnDescribe: 2,
		versionCreateDenials:     []string{"AgentCore GetAgentRuntimeEndpoint: AccessDeniedException"},
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	workflowservice.RegisterWorkflowServiceServer(server, workflowService)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	const config = `
terraform {
  required_providers {
    temporalns = { source = "chanric/temporal-ns" }
  }
}
provider "temporalns" {
  endpoint  = "localhost:7233"
  namespace = "deployment-test"
}
variable "cooloff_ms" {
  type    = number
  default = null
}
variable "endpoint" {
  type    = string
  default = "build_1"
}
variable "lambda" {
  type    = bool
  default = false
}
resource "temporalns_worker_deployment" "test" {}
resource "terraform_data" "endpoint" {
  input = "arn:aws:bedrock-agentcore:us-west-2:123456789012:runtime/assistant-a1b2c3d4e5/runtime-endpoint/${var.endpoint}"
}
resource "temporalns_worker_deployment_version" "test" {
  deployment_name = temporalns_worker_deployment.test.name
  build_id        = "build-1"
  scaling_group = !var.lambda ? null : {
    lambda_function_arn = "arn:aws:lambda:us-west-2:123456789012:function:test-worker:2"
    invocation_role_arn = "arn:aws:iam::123456789012:role/test-invocation"
    external_id         = "test-external-id"
  }
  agent_core = var.lambda ? null : {
    endpoint_arn        = terraform_data.endpoint.output
    invocation_role_arn = "arn:aws:iam::123456789012:role/test-invocation"
    external_id         = "test-external-id"
    scale_up_cooloff_ms = var.cooloff_ms
  }
}
`
	runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, listener.Addr().String(), "")
	runTerraform(0, "apply", "-auto-approve")
	workflowService.mu.Lock()
	describes := workflowService.versionDescribes
	workflowService.mu.Unlock()
	if describes != 2 {
		t.Fatalf("expected apply to wait for Task Queue registration on the second describe, got %d describes", describes)
	}
	runTerraform(0, "plan", "-detailed-exitcode")
	group := workflowService.snapshot().GetScalingGroups()["default"]
	if group.GetProvider().GetType() != "aws-agentcore" || group.GetScaler().GetType() != "no-sync" || group.GetScaler().GetDetails() != nil {
		t.Fatal("expected AgentCore with the default no-sync scaler")
	}
	var details map[string]string
	if err := converter.GetDefaultDataConverter().FromPayload(group.GetProvider().GetDetails(), &details); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(details, map[string]string{
		"endpoint_arn":     "arn:aws:bedrock-agentcore:us-west-2:123456789012:runtime/assistant-a1b2c3d4e5/runtime-endpoint/build_1",
		"role":             "arn:aws:iam::123456789012:role/test-invocation",
		"role_external_id": "test-external-id",
	}) {
		t.Fatalf("unexpected AgentCore provider details: %v", details)
	}

	runTerraform(0, "apply", "-auto-approve", "-var=cooloff_ms=0")
	runTerraform(0, "state", "rm", "temporalns_worker_deployment_version.test")
	runTerraform(0, "import", "-var=cooloff_ms=0", "temporalns_worker_deployment_version.test", workflowService.name()+"/build-1")
	runTerraform(0, "plan", "-detailed-exitcode", "-var=cooloff_ms=0")

	runTerraform(0, "apply", "-auto-approve", "-var=endpoint=build_1b")
	if paths := workflowService.lastUpdatePaths(); !slices.Equal(paths, []string{"provider.details", "scaler.details"}) {
		t.Fatalf("expected the endpoint to change and the cooloff to reset, got %v", paths)
	}
	runTerraform(0, "plan", "-detailed-exitcode", "-var=endpoint=build_1b")

	for _, target := range []struct{ lambda, providerType string }{{"true", "aws-lambda"}, {"false", "aws-agentcore"}} {
		runTerraform(0, "apply", "-auto-approve", "-var=lambda="+target.lambda)
		runTerraform(0, "plan", "-detailed-exitcode", "-var=lambda="+target.lambda)
		if got := workflowService.snapshot().GetScalingGroups()["default"].GetProvider().GetType(); got != target.providerType {
			t.Fatalf("expected provider type %s, got %s", target.providerType, got)
		}
	}
	runTerraform(0, "destroy", "-auto-approve")
	if workflowService.snapshot() != nil {
		t.Fatal("expected the AgentCore Worker Deployment Version to be deleted")
	}

	t.Run("RegistrationOptOut", func(t *testing.T) {
		workflowService.mu.Lock()
		workflowService.taskQueueReadyOnDescribe = 0
		workflowService.versionDescribes = 0
		workflowService.mu.Unlock()
		const setting = "  wait_for_task_queues = var.wait\n"
		optOutConfig := strings.Replace(config, "  agent_core =", setting+"  agent_core =", 1) + `
variable "wait" {
  type    = bool
  default = null
}
`
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, optOutConfig, listener.Addr().String(), "")
		runTerraform(0, "apply", "-auto-approve", "-var=wait=false")
		workflowService.mu.Lock()
		describes := workflowService.versionDescribes
		workflowService.mu.Unlock()
		if describes != 0 {
			t.Fatalf("expected no registration checks when disabled, got %d", describes)
		}
		runTerraform(0, "plan", "-detailed-exitcode", "-var=wait=false")
		workflowService.mu.Lock()
		workflowService.taskQueueReadyOnDescribe = 1
		workflowService.mu.Unlock()
		output := runTerraform(0, "apply", "-auto-approve")
		if !strings.Contains(output, "0 added, 1 changed, 0 destroyed") {
			t.Fatalf("expected removing the opt-out to enable waiting in place: %s", output)
		}
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("RegistrationFailure", func(t *testing.T) {
		const route = `
resource "temporalns_worker_deployment_current" "test" {
  deployment_name  = temporalns_worker_deployment_version.test.deployment_name
  build_id         = temporalns_worker_deployment_version.test.build_id
  allow_no_pollers = true
}
`
		workflowService.mu.Lock()
		workflowService.failNextVersionDescribe = true
		workflowService.mu.Unlock()
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config+route, listener.Addr().String(), "")
		output := runTerraform(1, "apply", "-auto-approve")
		if !strings.Contains(output, "registration check failed") {
			t.Fatalf("expected registration error, got %s", output)
		}
		if workflowService.current() != "" || workflowService.snapshot() == nil {
			t.Fatal("expected a created version with no Current route")
		}
		if state := runTerraform(0, "state", "list"); !strings.Contains(state, "temporalns_worker_deployment_version.test") {
			t.Fatalf("created version missing from Terraform state: %s", state)
		}
		runTerraform(0, "apply", "-auto-approve")
		if workflowService.current() != "build-1" {
			t.Fatal("expected the next apply to promote build-1")
		}
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "destroy", "-auto-approve")
	})
}
