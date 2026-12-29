//go:build integration

package integration

import (
	"net"
	"strings"
	"testing"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

func TestCloudRunWorkerDeploymentVersion(t *testing.T) {
	terraformBinary := findBinary(t, "TF_ACC_TERRAFORM_PATH", "terraform")
	cliConfigPath := buildTerraformProvider(t)
	const tokenDenied = "default: worker pool not found: rpc error: code = Unauthenticated desc = transport: per-RPC creds failed due to error: impersonate: status code 403: Permission 'iam.serviceAccounts.getAccessToken' denied on resource (or it may not exist)"
	workflowService := &deploymentVersionTestService{
		taskQueueReadyOnDescribe: 1,
		versionCreateDenials: []string{
			tokenDenied,
			"default: worker pool not found: rpc error: code = PermissionDenied desc = Permission 'run.workerpools.get' denied on resource",
		},
		versionUpdateDenial: tokenDenied,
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
variable "max_instances" {
  type    = number
  default = 1
}
resource "temporalns_worker_deployment" "test" {}
resource "terraform_data" "worker_pool" {
  input = "my-worker-pool"
}
resource "temporalns_worker_deployment_version" "test" {
  deployment_name = temporalns_worker_deployment.test.name
  build_id        = "build-1"
  cloud_run = {
    project_id              = "my-project"
    region                  = "us-central1"
    worker_pool             = terraform_data.worker_pool.output
    invoker_service_account = "invoker@my-project.iam.gserviceaccount.com"
    min_instances           = 0
    max_instances           = var.max_instances
    initial_instances       = 0
    utilization_target      = 0.8
    scale_down_stabilization_ms = 90000
  }
}
`
	runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, listener.Addr().String(), "")
	runTerraform(0, "apply", "-auto-approve")
	runTerraform(0, "plan", "-detailed-exitcode")

	group := workflowService.snapshot().GetScalingGroups()["default"]
	if group.GetProvider().GetType() != "gcp-cloud-run" || group.GetScaler().GetType() != "rate-based" {
		t.Fatal("expected the Cloud Run provider with the rate-based scaler")
	}
	dataConverter := converter.GetDefaultDataConverter()
	var providerDetails map[string]string
	if err := dataConverter.FromPayload(group.GetProvider().GetDetails(), &providerDetails); err != nil {
		t.Fatal(err)
	}
	if providerDetails["project"] != "my-project" || providerDetails["region"] != "us-central1" ||
		providerDetails["worker_pool"] != "my-worker-pool" || providerDetails["service_account"] != "invoker@my-project.iam.gserviceaccount.com" {
		t.Fatalf("unexpected Cloud Run provider details: %v", providerDetails)
	}
	var scalerDetails map[string]float64
	if err := dataConverter.FromPayload(group.GetScaler().GetDetails(), &scalerDetails); err != nil {
		t.Fatal(err)
	}
	minCount, hasMinCount := scalerDetails["min_count"]
	initialCount, hasInitialCount := scalerDetails["initial_count"]
	if !hasMinCount || !hasInitialCount || minCount != 0 || initialCount != 0 ||
		scalerDetails["max_count"] != 1 || scalerDetails["utilization_target"] != 0.8 || scalerDetails["no_sync_quiet_ms"] != 90000 {
		t.Fatalf("unexpected Cloud Run scaler details: %v", scalerDetails)
	}

	updated := runTerraform(0, "apply", "-auto-approve", "-var=max_instances=2")
	if !strings.Contains(updated, "0 added, 1 changed, 0 destroyed") {
		t.Fatalf("expected Cloud Run scaler update in place:\n%s", updated)
	}
	updatedGroup := workflowService.snapshot().GetScalingGroups()["default"]
	if !proto.Equal(group.GetProvider(), updatedGroup.GetProvider()) {
		t.Fatal("scaler update changed the Worker Pool")
	}
	if err := dataConverter.FromPayload(updatedGroup.GetScaler().GetDetails(), &scalerDetails); err != nil {
		t.Fatal(err)
	}
	if scalerDetails["max_count"] != 2 {
		t.Fatalf("max_count did not change: %v", scalerDetails)
	}

	runTerraform(0, "state", "rm", "temporalns_worker_deployment_version.test")
	runTerraform(0, "import", "-var=max_instances=2", "temporalns_worker_deployment_version.test", workflowService.name()+"/build-1")
	runTerraform(0, "plan", "-detailed-exitcode", "-var=max_instances=2")
	runTerraform(0, "destroy", "-auto-approve", "-var=max_instances=2")
	if workflowService.snapshot() != nil {
		t.Fatal("expected the Cloud Run Worker Deployment Version to be deleted")
	}
}
