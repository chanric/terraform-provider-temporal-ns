//go:build integration

package integration

import (
	"context"
	"maps"
	"net"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	computepb "go.temporal.io/api/compute/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

func TestWorkerDeploymentVersionProvider(t *testing.T) {
	terraformBinary := findBinary(t, "TF_ACC_TERRAFORM_PATH", "terraform")
	cliConfigPath := buildTerraformProvider(t)

	workflowService := &deploymentVersionTestService{
		taskQueueReadyOnDescribe: 1,
		// Temporal reports IAM that AWS hasn't applied yet as either error, depending on which Lambda call it denies.
		versionCreateDenials: []string{
			"default: cannot access the compute resource: Lambda GetFunction AccessDeniedException",
			"default: failed to invoke lambda: operation error Lambda: Invoke, https response error StatusCode: 403, api error AccessDeniedException",
		},
		drainFirstVersionDelete: true,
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
variable "metadata" {
  type    = map(string)
  default = null
}
resource "temporalns_worker_deployment" "test" {}
resource "terraform_data" "worker_environment" {
  input = temporalns_worker_deployment.test.name
}
resource "temporalns_worker_deployment_version" "test" {
  deployment_name = terraform_data.worker_environment.output
  build_id        = "build-1"
  metadata        = var.metadata
  scaling_group = {
    lambda_function_arn = "arn:aws:lambda:us-west-2:123456789012:function:test-worker:2"
    invocation_role_arn = "arn:aws:iam::123456789012:role/test-invocation"
    external_id         = "test-external-id"
    scale_up_cooloff_ms = var.cooloff_ms
  }
}
resource "temporalns_worker_deployment_current" "test" {
  deployment_name = temporalns_worker_deployment_version.test.deployment_name
  build_id = temporalns_worker_deployment_version.test.build_id
  allow_no_pollers = true
}
`
	runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, listener.Addr().String(), "")
	runTerraform(0, "apply", "-auto-approve")
	runTerraform(0, "plan", "-detailed-exitcode")
	deploymentName := workflowService.name()
	if !regexp.MustCompile(`^worker_deployment_[a-z2-7]{6}$`).MatchString(deploymentName) {
		t.Fatalf("unexpected generated Worker Deployment name %q", deploymentName)
	}

	created := workflowService.snapshot().GetScalingGroups()["default"]
	if created.GetProvider().GetType() != "aws-lambda" || created.GetScaler().GetType() != "no-sync" {
		t.Fatal("create did not configure the default Lambda scaling group")
	}
	var providerDetails map[string]string
	if err := converter.GetDefaultDataConverter().FromPayload(created.GetProvider().GetDetails(), &providerDetails); err != nil {
		t.Fatal(err)
	}
	if providerDetails["arn"] != "arn:aws:lambda:us-west-2:123456789012:function:test-worker:2" ||
		providerDetails["role"] != "arn:aws:iam::123456789012:role/test-invocation" ||
		providerDetails["role_external_id"] != "test-external-id" {
		t.Fatal("create did not send the configured Lambda, invocation role, and External ID")
	}

	if currentBuildID := workflowService.current(); currentBuildID != "build-1" {
		t.Fatalf("expected build-1 to be Current, got %q", currentBuildID)
	}
	runTerraform(0, "state", "rm", "temporalns_worker_deployment_current.test", "temporalns_worker_deployment_version.test", "temporalns_worker_deployment.test")
	runTerraform(0, "import", "temporalns_worker_deployment.test", deploymentName)
	runTerraform(0, "import", "temporalns_worker_deployment_version.test", deploymentName+"/build-1")
	runTerraform(0, "import", "temporalns_worker_deployment_current.test", deploymentName)
	runTerraform(0, "apply", "-auto-approve")
	runTerraform(0, "plan", "-detailed-exitcode")

	workflowService.mu.Lock()
	workflowService.currentBuildID = "external-change"
	workflowService.mu.Unlock()
	routePlan := runTerraform(2, "plan", "-detailed-exitcode")
	if !strings.Contains(routePlan, "external-change") {
		t.Fatalf("expected Terraform to detect an out-of-band promotion:\n%s", routePlan)
	}
	runTerraform(0, "apply", "-auto-approve")
	if currentBuildID := workflowService.current(); currentBuildID != "build-1" {
		t.Fatalf("expected Terraform to restore build-1, got %q", currentBuildID)
	}

	updated := runTerraform(0, "apply", "-auto-approve", "-var=cooloff_ms=150")
	if !strings.Contains(updated, "0 added, 1 changed, 0 destroyed") {
		t.Fatalf("expected scaler update in place:\n%s", updated)
	}
	runTerraform(0, "plan", "-detailed-exitcode", "-var=cooloff_ms=150")
	if paths := workflowService.lastUpdatePaths(); !slices.Equal(paths, []string{"scaler.details"}) {
		t.Fatalf("expected only the scaler details to change, got %v", paths)
	}

	workflowService.mu.Lock()
	drifted, err := converter.GetDefaultDataConverter().ToPayload(map[string]int64{"scale_up_cooloff_ms": 250})
	if err == nil {
		workflowService.config.ScalingGroups["default"].Scaler.Details = drifted
	}
	workflowService.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	plan := runTerraform(2, "plan", "-detailed-exitcode", "-var=cooloff_ms=150")
	if !strings.Contains(plan, "250 -> 150") {
		t.Fatalf("expected detected scaler drift:\n%s", plan)
	}

	runTerraform(0, "apply", "-auto-approve")
	reset := workflowService.snapshot().GetScalingGroups()["default"]
	if reset.GetScaler().GetDetails() != nil || !proto.Equal(reset.GetProvider(), created.GetProvider()) {
		t.Fatal("removing the scaler setting should reset the default while preserving the Lambda target")
	}
	runTerraform(0, "plan", "-detailed-exitcode")

	providerDetails["arn"] = "arn:aws:lambda:us-west-2:123456789012:function:test-worker"
	unqualified, err := converter.GetDefaultDataConverter().ToPayload(providerDetails)
	if err != nil {
		t.Fatal(err)
	}
	workflowService.mu.Lock()
	workflowService.config.ScalingGroups["default"].Provider.Details = unqualified
	workflowService.mu.Unlock()
	runTerraform(0, "apply", "-auto-approve")
	if repaired := workflowService.snapshot().GetScalingGroups()["default"]; !proto.Equal(repaired.GetProvider(), created.GetProvider()) {
		t.Fatal("expected Terraform to restore the numbered Lambda version")
	}

	commitMetadata := `-var=metadata={"commit"="abc123","release"="v1"}`
	runTerraform(0, "apply", "-auto-approve", commitMetadata)
	runTerraform(0, "plan", "-detailed-exitcode", commitMetadata)
	checkVersionMetadata(t, workflowService, map[string]string{"commit": "abc123", "release": "v1"})
	external, err := converter.GetDefaultDataConverter().ToPayload("external")
	if err != nil {
		t.Fatal(err)
	}
	workflowService.mu.Lock()
	workflowService.metadata["commit"] = external
	workflowService.metadata["other-tool"] = external
	workflowService.mu.Unlock()
	metadataPlan := runTerraform(2, "plan", "-detailed-exitcode", commitMetadata)
	if !strings.Contains(metadataPlan, `"external" -> "abc123"`) || strings.Contains(metadataPlan, "other-tool") {
		t.Fatalf("expected drift only for the managed metadata entry:\n%s", metadataPlan)
	}
	number, err := converter.GetDefaultDataConverter().ToPayload(123)
	if err != nil {
		t.Fatal(err)
	}
	workflowService.mu.Lock()
	workflowService.metadata["commit"] = number
	workflowService.mu.Unlock()
	runTerraform(2, "plan", "-detailed-exitcode", `-var=metadata={"commit"="123","release"="v1"}`)
	runTerraform(0, "apply", "-auto-approve", `-var=metadata={"commit"="abc123"}`)
	checkVersionMetadata(t, workflowService, map[string]string{"commit": "abc123", "other-tool": "external"})
	runTerraform(0, "apply", "-auto-approve")
	checkVersionMetadata(t, workflowService, map[string]string{"other-tool": "external"})

	// Terraform tracks metadata it wrote before a failed scaling update, so reverting removes it.
	workflowService.mu.Lock()
	workflowService.versionUpdateDenial = "scaling update rejected"
	workflowService.mu.Unlock()
	runTerraform(1, "apply", "-auto-approve", "-var=cooloff_ms=175", `-var=metadata={"release"="v2"}`)
	checkVersionMetadata(t, workflowService, map[string]string{"release": "v2", "other-tool": "external"})
	runTerraform(0, "apply", "-auto-approve")
	checkVersionMetadata(t, workflowService, map[string]string{"other-tool": "external"})

	runTerraform(0, "apply", "-auto-approve", "-replace=temporalns_worker_deployment.test", commitMetadata)
	checkVersionMetadata(t, workflowService, map[string]string{"commit": "abc123", "release": "v1"})
	if replacementName := workflowService.name(); replacementName == "" || replacementName == deploymentName {
		t.Fatalf("expected a new generated name for the replacement, got %q", replacementName)
	}
	runTerraform(0, "plan", "-detailed-exitcode", commitMetadata)

	runTerraform(0, "destroy", "-auto-approve")
	if workflowService.snapshot() != nil {
		t.Fatal("expected the Worker Deployment Version to be deleted")
	}
	_, err = workflowService.DescribeWorkerDeployment(t.Context(), &workflowservice.DescribeWorkerDeploymentRequest{
		Namespace: "deployment-test", DeploymentName: deploymentName,
	})
	if _, notFound := err.(*serviceerror.NotFound); !notFound {
		t.Fatalf("expected the Worker Deployment to be deleted, got %v", err)
	}
}

type deploymentVersionTestService struct {
	workflowservice.UnimplementedWorkflowServiceServer
	mu                       sync.Mutex
	deploymentName           string
	currentBuildID           string
	versionCreateDenials     []string
	versionUpdateDenial      string
	drainFirstVersionDelete  bool
	taskQueueReadyOnDescribe int
	versionDescribes         int
	failNextVersionDescribe  bool
	// Temporal returns the same failure for a repeated request ID.
	deniedRequests map[string]error
	updatePaths    []string
	config         *computepb.ComputeConfig
	metadata       map[string]*commonpb.Payload
}

func (*deploymentVersionTestService) GetSystemInfo(context.Context, *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{}, nil
}

func (s *deploymentVersionTestService) snapshot() *computepb.ComputeConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return proto.CloneOf(s.config)
}

func (s *deploymentVersionTestService) current() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.currentBuildID
}

func (s *deploymentVersionTestService) name() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deploymentName
}

func validTestVersion(namespace, deploymentName string, version *deploymentpb.WorkerDeploymentVersion) bool {
	return namespace == "deployment-test" && deploymentName != "" && version.GetDeploymentName() == deploymentName && version.GetBuildId() == "build-1"
}

func (s *deploymentVersionTestService) CreateWorkerDeployment(_ context.Context, request *workflowservice.CreateWorkerDeploymentRequest) (*workflowservice.CreateWorkerDeploymentResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if request.GetNamespace() != "deployment-test" || request.GetDeploymentName() == "" || request.GetRequestId() == "" {
		return nil, serviceerror.NewInvalidArgument("unexpected Worker Deployment create request")
	}
	if s.deploymentName != "" {
		return nil, serviceerror.NewAlreadyExists("Worker Deployment already exists")
	}
	s.deploymentName = request.GetDeploymentName()
	return &workflowservice.CreateWorkerDeploymentResponse{}, nil
}

func (s *deploymentVersionTestService) DescribeWorkerDeployment(_ context.Context, request *workflowservice.DescribeWorkerDeploymentRequest) (*workflowservice.DescribeWorkerDeploymentResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if request.GetNamespace() != "deployment-test" || s.deploymentName == "" || request.GetDeploymentName() != s.deploymentName {
		return nil, serviceerror.NewNotFound("Worker Deployment not found")
	}
	routing := &deploymentpb.RoutingConfig{}
	if s.currentBuildID != "" {
		routing.CurrentDeploymentVersion = &deploymentpb.WorkerDeploymentVersion{
			DeploymentName: s.deploymentName,
			BuildId:        s.currentBuildID,
		}
	}
	return &workflowservice.DescribeWorkerDeploymentResponse{
		WorkerDeploymentInfo: &deploymentpb.WorkerDeploymentInfo{
			Name:          request.GetDeploymentName(),
			RoutingConfig: routing,
		},
		ConflictToken: []byte(s.currentBuildID),
	}, nil
}

func (s *deploymentVersionTestService) SetWorkerDeploymentCurrentVersion(_ context.Context, request *workflowservice.SetWorkerDeploymentCurrentVersionRequest) (*workflowservice.SetWorkerDeploymentCurrentVersionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if request.GetNamespace() != "deployment-test" || s.deploymentName == "" || request.GetDeploymentName() != s.deploymentName {
		return nil, serviceerror.NewNotFound("Worker Deployment not found")
	}
	if string(request.GetConflictToken()) != s.currentBuildID {
		return nil, serviceerror.NewFailedPrecondition("routing changed after it was read")
	}
	if request.GetBuildId() != "" && (s.config == nil || request.GetBuildId() != "build-1" || !request.GetAllowNoPollers()) {
		return nil, serviceerror.NewFailedPrecondition("register the Serverless Worker version before promotion")
	}
	s.currentBuildID = request.GetBuildId()
	return &workflowservice.SetWorkerDeploymentCurrentVersionResponse{}, nil
}

func (s *deploymentVersionTestService) DeleteWorkerDeployment(_ context.Context, request *workflowservice.DeleteWorkerDeploymentRequest) (*workflowservice.DeleteWorkerDeploymentResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if request.GetNamespace() != "deployment-test" || s.deploymentName == "" || request.GetDeploymentName() != s.deploymentName {
		return nil, serviceerror.NewNotFound("Worker Deployment not found")
	}
	if s.config != nil {
		return nil, serviceerror.NewFailedPrecondition("the Worker Deployment still has a version")
	}
	s.deploymentName = ""
	return &workflowservice.DeleteWorkerDeploymentResponse{}, nil
}

func (s *deploymentVersionTestService) CreateWorkerDeploymentVersion(_ context.Context, request *workflowservice.CreateWorkerDeploymentVersionRequest) (*workflowservice.CreateWorkerDeploymentVersionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if request.GetRequestId() == "" {
		return nil, serviceerror.NewInvalidArgument("Worker Deployment Version create request is missing a request ID")
	}
	if !validTestVersion(request.GetNamespace(), s.deploymentName, request.GetDeploymentVersion()) {
		return nil, serviceerror.NewNotFound("create the parent Worker Deployment before the Worker Deployment Version")
	}
	if s.config != nil {
		return nil, serviceerror.NewAlreadyExists("Worker Deployment Version already exists")
	}
	if err := s.deniedRequests[request.GetRequestId()]; err != nil {
		return nil, err
	}
	if len(s.versionCreateDenials) > 0 {
		denial := s.versionCreateDenials[0]
		s.versionCreateDenials = s.versionCreateDenials[1:]
		return nil, s.deny(request.GetRequestId(), denial)
	}
	s.config = proto.CloneOf(request.GetComputeConfig())
	return &workflowservice.CreateWorkerDeploymentVersionResponse{}, nil
}

func (s *deploymentVersionTestService) DescribeWorkerDeploymentVersion(_ context.Context, request *workflowservice.DescribeWorkerDeploymentVersionRequest) (*workflowservice.DescribeWorkerDeploymentVersionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	config := proto.CloneOf(s.config)
	if config == nil || !validTestVersion(request.GetNamespace(), s.deploymentName, request.GetDeploymentVersion()) {
		return nil, serviceerror.NewNotFound("Worker Deployment Version not found")
	}
	if s.failNextVersionDescribe {
		s.failNextVersionDescribe = false
		return nil, serviceerror.NewInvalidArgument("registration check failed")
	}
	s.versionDescribes++
	info := &deploymentpb.WorkerDeploymentVersionInfo{
		ComputeConfig: config, Metadata: &deploymentpb.VersionMetadata{Entries: maps.Clone(s.metadata)},
	}
	if s.taskQueueReadyOnDescribe > 0 && s.versionDescribes >= s.taskQueueReadyOnDescribe {
		info.TaskQueueInfos = []*deploymentpb.WorkerDeploymentVersionInfo_VersionTaskQueueInfo{{Name: "payments"}}
	}
	return &workflowservice.DescribeWorkerDeploymentVersionResponse{WorkerDeploymentVersionInfo: info}, nil
}

func (s *deploymentVersionTestService) UpdateWorkerDeploymentVersionComputeConfig(_ context.Context, request *workflowservice.UpdateWorkerDeploymentVersionComputeConfigRequest) (*workflowservice.UpdateWorkerDeploymentVersionComputeConfigResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.config == nil || !validTestVersion(request.GetNamespace(), s.deploymentName, request.GetDeploymentVersion()) {
		return nil, serviceerror.NewNotFound("Worker Deployment Version not found")
	}
	if request.GetRequestId() == "" {
		return nil, serviceerror.NewInvalidArgument("Worker Deployment Version update request is missing a request ID")
	}
	if err := s.deniedRequests[request.GetRequestId()]; err != nil {
		return nil, err
	}
	if s.versionUpdateDenial != "" {
		denial := s.versionUpdateDenial
		s.versionUpdateDenial = ""
		return nil, s.deny(request.GetRequestId(), denial)
	}
	update := request.GetComputeConfigScalingGroups()["default"]
	if len(request.GetComputeConfigScalingGroups()) != 1 {
		return nil, serviceerror.NewInvalidArgument("expected only the default scaling group to change")
	}
	desired, current := proto.CloneOf(update.GetScalingGroup()), s.config.ScalingGroups["default"]
	for _, path := range update.GetUpdateMask().GetPaths() {
		switch path {
		case "provider.type":
			current.Provider.Type = desired.GetProvider().GetType()
		case "provider.details":
			current.Provider.Details = desired.GetProvider().GetDetails()
		case "scaler.type":
			current.Scaler.Type = desired.GetScaler().GetType()
		case "scaler.details":
			current.Scaler.Details = desired.GetScaler().GetDetails()
		default:
			return nil, serviceerror.NewInvalidArgument("unexpected update mask path " + path)
		}
	}
	s.updatePaths = update.GetUpdateMask().GetPaths()
	return &workflowservice.UpdateWorkerDeploymentVersionComputeConfigResponse{}, nil
}

func (s *deploymentVersionTestService) deny(requestID, message string) error {
	if s.deniedRequests == nil {
		s.deniedRequests = make(map[string]error)
	}
	s.deniedRequests[requestID] = serviceerror.NewFailedPrecondition(message)
	return s.deniedRequests[requestID]
}

func (s *deploymentVersionTestService) lastUpdatePaths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updatePaths
}

func (s *deploymentVersionTestService) DeleteWorkerDeploymentVersion(_ context.Context, request *workflowservice.DeleteWorkerDeploymentVersionRequest) (*workflowservice.DeleteWorkerDeploymentVersionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.config == nil || !validTestVersion(request.GetNamespace(), s.deploymentName, request.GetDeploymentVersion()) {
		return nil, serviceerror.NewNotFound("Worker Deployment Version not found")
	}
	if s.currentBuildID == request.GetDeploymentVersion().GetBuildId() {
		return nil, serviceerror.NewFailedPrecondition("clear the Current route before deleting the version")
	}
	if request.GetSkipDrainage() {
		return nil, serviceerror.NewInvalidArgument("Terraform must respect Worker Deployment Version drainage")
	}
	if s.drainFirstVersionDelete {
		s.drainFirstVersionDelete = false
		return nil, serviceerror.NewFailedPrecondition("version cannot be deleted since it is draining")
	}
	s.config = nil
	s.metadata = nil
	return &workflowservice.DeleteWorkerDeploymentVersionResponse{}, nil
}

func (s *deploymentVersionTestService) UpdateWorkerDeploymentVersionMetadata(_ context.Context, request *workflowservice.UpdateWorkerDeploymentVersionMetadataRequest) (*workflowservice.UpdateWorkerDeploymentVersionMetadataResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.config == nil || !validTestVersion(request.GetNamespace(), s.deploymentName, request.GetDeploymentVersion()) {
		return nil, serviceerror.NewNotFound("Worker Deployment Version not found")
	}
	if s.metadata == nil {
		s.metadata = make(map[string]*commonpb.Payload)
	}
	maps.Copy(s.metadata, request.GetUpsertEntries())
	for _, key := range request.GetRemoveEntries() {
		delete(s.metadata, key)
	}
	return &workflowservice.UpdateWorkerDeploymentVersionMetadataResponse{}, nil
}
